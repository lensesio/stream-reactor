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

import cats.implicits._
import cats.implicits.catsSyntaxEitherId
import cats.implicits.toShow
import com.google.api.gax.paging.Page
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.Storage.BlobListOption
import com.google.cloud.storage.Storage.BlobSourceOption
import com.google.cloud.storage.Storage.BlobTargetOption
import com.google.cloud.storage.StorageException
import com.typesafe.scalalogging.LazyLogging
import io.circe.Encoder
import io.circe.syntax.EncoderOps
import io.lenses.streamreactor.connect.cloud.common.config.ConnectorTaskId
import io.lenses.streamreactor.connect.cloud.common.config.ObjectMetadata
import io.lenses.streamreactor.connect.cloud.common.model.UploadableFile
import io.lenses.streamreactor.connect.cloud.common.model.UploadableString
import io.lenses.streamreactor.connect.cloud.common.sink.seek.NoOverwriteExistingObject
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectProtection
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectWithETag
import io.lenses.streamreactor.connect.cloud.common.storage.ConditionalDelete
import io.lenses.streamreactor.connect.cloud.common.storage.DeleteOutcome
import io.lenses.streamreactor.connect.cloud.common.storage.DeletePreconditionFailedException
import io.lenses.streamreactor.connect.cloud.common.storage.ExtensionFilter
import io.lenses.streamreactor.connect.cloud.common.storage.FileCreateError
import io.lenses.streamreactor.connect.cloud.common.storage.FileDeleteError
import io.lenses.streamreactor.connect.cloud.common.storage.FileListError
import io.lenses.streamreactor.connect.cloud.common.storage.FileLoadError
import io.lenses.streamreactor.connect.cloud.common.storage.GeneralFileLoadError
import io.lenses.streamreactor.connect.cloud.common.storage.FileMoveError
import io.lenses.streamreactor.connect.cloud.common.storage.FileNotFoundError
import io.lenses.streamreactor.connect.cloud.common.storage.NonOverwriteFileExistsError
import io.lenses.streamreactor.connect.cloud.common.storage.ListOfKeysResponse
import io.lenses.streamreactor.connect.cloud.common.storage.ListOfMetadataResponse
import io.lenses.streamreactor.connect.cloud.common.storage.PathError
import io.lenses.streamreactor.connect.cloud.common.storage.StorageInterface
import io.lenses.streamreactor.connect.cloud.common.storage.UploadError
import io.lenses.streamreactor.connect.cloud.common.storage.UploadFailedError
import io.lenses.streamreactor.connect.cloud.common.storage.FileTouchError

import java.io.InputStream
import java.nio.channels.Channels
import java.time.Instant
import scala.annotation.tailrec
import scala.jdk.CollectionConverters.IterableHasAsScala
import scala.util.Failure
import scala.util.Success
import scala.util.Try

class GCPStorageStorageInterface(
  connectorTaskId: ConnectorTaskId,
  storage:         Storage,
  extensionFilter: Option[ExtensionFilter],
) extends StorageInterface[GCPStorageFileMetadata]
    with LazyLogging {
  override def uploadFile(source: UploadableFile, bucket: String, path: String): Either[UploadError, String] = {
    logger.debug(s"[{}] GCP Uploading file from local {} to Storage {}:{}", connectorTaskId.show, source, bucket, path)
    for {
      file <- source.validate.toEither
      eTag <- Try {
        val blobId   = BlobId.of(bucket, path)
        val blobInfo = BlobInfo.newBuilder(blobId).build()
        val blob     = storage.createFrom(blobInfo, file.toPath)
        logger.debug(s"[{}] Completed upload from local {} to Storage {}:{}",
                     connectorTaskId.show,
                     source,
                     bucket,
                     path,
        )
        String.valueOf(blob.getGeneration)
      }.toEither.leftMap { ex: Throwable =>
        logger.error(s"[{}] Failed upload from local {} to Storage {}:{}. Reason:{}",
                     connectorTaskId.show,
                     source,
                     bucket,
                     path,
                     ex,
        )
        UploadFailedError(ex, source.file)
      }
    } yield eTag

  }

  override def close(): Unit = Try(storage.close()).getOrElse(())

  private def usingBlob[X](bucket: String, path: String)(f: Option[Blob] => X): Either[FileLoadError, X] =
    Try {
      val blob     = storage.get(BlobId.of(bucket, path))
      val optiBlob = Option(blob)
      f(optiBlob)
    }.toEither.leftMap {
      case se: StorageException if se.getCode == 404 =>
        FileNotFoundError(se, path)
      case other =>
        GeneralFileLoadError(other, path)
    }

  override def pathExists(bucket: String, path: String): Either[PathError, Boolean] =
    usingBlob[Boolean](bucket, path) {
      maybeBlob =>
        maybeBlob.nonEmpty && maybeBlob.exists(blob => blob.exists())
    }.leftMap(fileLoadError => PathError(fileLoadError.exception, fileLoadError.fileName))

  override def getBlob(bucket: String, path: String): Either[FileLoadError, InputStream] =
    usingBlob[InputStream](bucket, path) {
      case Some(blob) =>
        val reader = blob.reader()
        Channels.newInputStream(reader)
      case None =>
        throw new IllegalStateException("No/null blob found (file doesn't exist?)")
    }

  override def getBlobAsString(bucket: String, path: String): Either[FileLoadError, String] =
    usingBlob[String](bucket, path) {
      case Some(blob) =>
        new String(blob.getContent())
      case None =>
        throw new IllegalStateException("No/null blob found (file doesn't exist?)")
    }

  override def getMetadata(bucket: String, path: String): Either[FileLoadError, ObjectMetadata] =
    usingBlob[ObjectMetadata](bucket, path) {
      case Some(blob) =>
        ObjectMetadata(blob.getSize, blob.getCreateTimeOffsetDateTime.toInstant)
      case None =>
        throw new IllegalStateException("No/null blob found (file doesn't exist?)")
    }

  override def writeStringToFile(bucket: String, path: String, data: UploadableString): Either[UploadError, Unit] = {
    logger.debug(s"[{}] Uploading file from data string ({}) to Storage {}:{}",
                 connectorTaskId.show,
                 data,
                 bucket,
                 path,
    )
    for {
      content <- data.validate.toEither
      _ <- Try {
        val blobId = BlobId.of(bucket, path)
        val blobInfo: BlobInfo = BlobInfo.newBuilder(blobId).build()
        storage.create(blobInfo, content.getBytes)
        logger.debug(s"[{}] Completed upload from data string ({}) to Storage {}:{}",
                     connectorTaskId.show,
                     data,
                     bucket,
                     path,
        )
      }.toEither.leftMap { ex: Throwable =>
        logger.error(s"[{}] Failed upload from data string ({}) to Storage {}:{}",
                     connectorTaskId.show,
                     data,
                     bucket,
                     path,
                     ex,
        )
        FileCreateError(ex, content)
      }
    } yield ()
  }

  override def writeBlobToFile[O](
    bucket:           String,
    path:             String,
    objectProtection: ObjectProtection[O],
  )(
    implicit
    encoder: Encoder[O],
  ): Either[UploadError, ObjectWithETag[O]] = {
    val content = objectProtection.wrappedObject.asJson.noSpaces

    Try {
      logger.debug(
        s"[{}] Uploading file from json object ({}) to Storage {}:{}",
        connectorTaskId.show,
        objectProtection.wrappedObject,
        bucket,
        path,
      )

      val blobId = BlobId.of(bucket, path)
      val blobInfo: BlobInfo = BlobInfo.newBuilder(blobId).build()
      val created = objectProtection match {
        case NoOverwriteExistingObject(_) =>
          storage.create(blobInfo, content.getBytes, BlobTargetOption.generationMatch(0L))
        case ObjectWithETag(_, eTag) =>
          storage.create(blobInfo, content.getBytes, BlobTargetOption.generationMatch(eTag.toLong))
        case _ => storage.create(blobInfo, content.getBytes)
      }
      logger.debug(
        s"[{}] Completed upload from data string ({}) to Storage {}:{}",
        connectorTaskId.show,
        objectProtection.wrappedObject,
        bucket,
        path,
      )
      new ObjectWithETag[O](objectProtection.wrappedObject, String.valueOf(created.getGeneration))
    }.toEither.leftMap {
      // NoOverwriteExistingObject lost the create race: the object already exists, so the
      // generationMatch(0L) precondition fails with 412. Recoverable — the caller re-reads and
      // adopts the lock. Scoped to NoOverwrite: an ObjectWithETag generationMatch mismatch also
      // surfaces as 412 but is the zombie-fencing signal and MUST stay fatal.
      case se: StorageException if objectProtection.isInstanceOf[NoOverwriteExistingObject[_]] && se.getCode == 412 =>
        logger.info(
          s"[{}] Lost no-overwrite create race uploading to Storage {}:{}",
          connectorTaskId.show,
          bucket,
          path,
        )
        NonOverwriteFileExistsError(se, path)
      case ex: Throwable =>
        logger.error(
          s"[{}] Failed upload from data string ({}) to Storage {}:{}",
          connectorTaskId.show,
          objectProtection.wrappedObject,
          bucket,
          path,
          ex,
        )
        FileCreateError(ex, content)
    }
  }

  override def deleteFiles(bucket: String, files: Seq[String]): Either[FileDeleteError, Unit] =
    if (files.nonEmpty) {
      val blobIds = files.map(BlobId.of(bucket, _))
      Try(storage.delete(blobIds: _*)).toEither.leftMap {
        ex: Throwable =>
          logger.error(s"[{}] Failed to delete files {} from bucket {}", connectorTaskId.show, files, bucket, ex)
          FileDeleteError(ex, files.mkString(","))
      }.map {
        _ => ()
      }
    } else {
      ().asRight
    }

  private def listFilesRecursive[RW, E](
    bucket:                String,
    prefix:                Option[String],
    fnResultWrapperCreate: (Seq[E], Option[Instant]) => RW,
    fnListElementCreate:   Blob => E,
  ): Either[FileListError, Option[RW]] = {

    @tailrec
    def listKeysRecursiveHelper(
      maybePage:       Option[Page[Blob]],
      accumulatedKeys: Seq[E],
      latestCreated:   Option[Instant],
    ): Option[RW] =
      maybePage match {
        case None =>
          Option.when(accumulatedKeys.nonEmpty)(fnResultWrapperCreate(accumulatedKeys, latestCreated))
        case Some(page: Page[Blob]) =>
          val pages = page.getValues.asScala
          val newKeys: Seq[E] =
            accumulatedKeys ++ pages
              .filter(isDataObject)
              .filter(p => extensionFilter.forall(_.filter(p.getName)))
              .map(p => fnListElementCreate(p))
          val newLatestCreated = pages.lastOption.map(_.getCreateTimeOffsetDateTime.toInstant).orElse(latestCreated)
          listKeysRecursiveHelper(Option(page.getNextPage), newKeys, newLatestCreated)
      }

    Try {
      val initialPage: Page[Blob] = storage.list(bucket, prefix.map(BlobListOption.prefix).toSeq: _*)
      listKeysRecursiveHelper(Option(initialPage), Nil, Option.empty)
    }.toEither.leftMap(FileListError(_, bucket, prefix))
  }

  override def listKeysRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfKeysResponse[GCPStorageFileMetadata]]] =
    listFilesRecursive(
      bucket,
      prefix,
      (accumulatedKeys: Seq[String], latestCreated: Option[Instant]) => {
        val filteredKeys = filterKeys(accumulatedKeys)
        ListOfKeysResponse[GCPStorageFileMetadata](
          bucket,
          prefix,
          filteredKeys,
          GCPStorageFileMetadata(filteredKeys.last, latestCreated.get),
        )
      },
      _.getName,
    )

  override def listFileMetaRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfMetadataResponse[GCPStorageFileMetadata]]] =
    listFilesRecursive(
      bucket,
      prefix,
      (accumulatedKeys: Seq[GCPStorageFileMetadata], _: Option[Instant]) => {
        val filteredKeys: Seq[GCPStorageFileMetadata] = filterKeys(accumulatedKeys)
        ListOfMetadataResponse[GCPStorageFileMetadata](
          bucket,
          prefix,
          filteredKeys,
          filteredKeys.last,
        )
      },
      p => GCPStorageFileMetadata(p.getName, p.getCreateTimeOffsetDateTime.toInstant),
    )

  trait Filterable[T] {
    def filter(extensionFilter: ExtensionFilter, t: T): Boolean
  }

  implicit val stringFilterable: Filterable[String] =
    (extensionFilter: ExtensionFilter, t: String) => extensionFilter.filter(t)

  implicit val metadataFilterable: Filterable[GCPStorageFileMetadata] =
    (extensionFilter: ExtensionFilter, t: GCPStorageFileMetadata) => extensionFilter.filter(t.file)

  private def filterKeys[T: Filterable](accumulatedKeys: Seq[T]): Seq[T] = {
    val filterable = implicitly[Filterable[T]]
    extensionFilter
      .map(ex => accumulatedKeys.filter(filterable.filter(ex, _)))
      .getOrElse(accumulatedKeys)
  }

  /**
   * Mirrors AwsS3StorageInterface's list filtering: directory markers (keys ending in "/",
   * e.g. console-created "folders") and zero-byte placeholder objects are never candidate
   * data files, so they are excluded before the extension filter is applied. This must run
   * while the Blob is still available, since object size isn't carried once mapped to a key
   * or to GCPStorageFileMetadata.
   *
   * Size is fail-open: Blob.getSize is a nullable java.lang.Long, and `forall` keeps the
   * object when size is unknown rather than silently dropping every blob whose listing
   * metadata omits it (which would starve the source with no error). Real zero-byte
   * placeholders always report size 0 and are still filtered; console-created folders are
   * still caught by the "/" rule.
   *
   * Sink lock-sweep safety: IndexManagerV2 lists ".lock" files via listFileMetaRecursive.
   * GCS locks are always written as non-empty JSON by writeBlobToFile (never zero-byte,
   * never "/"-suffixed), so this filter cannot hide a real lock — that is a property of
   * writeBlobToFile, not of the filter itself.
   */
  private def isDataObject(blob: Blob): Boolean =
    !blob.getName.endsWith("/") && Option(blob.getSize).forall(_.longValue() > 0)

  override def list(
    bucket:     String,
    prefix:     Option[String],
    lastFile:   Option[GCPStorageFileMetadata],
    numResults: Int,
  ): Either[FileListError, Option[ListOfKeysResponse[GCPStorageFileMetadata]]] = {

    val blobListOptions =
      Seq(BlobListOption.pageSize(numResults.toLong)) ++
        lastFile.map(md => BlobListOption.startOffset(md.file)).toSeq ++
        prefix.map(pf => BlobListOption.prefix(pf)).toSeq

    Try(storage.list(bucket, blobListOptions: _*)).toEither match {
      case Left(ex) => FileListError(ex, bucket, prefix).asLeft
      case Right(page) =>
        val pageValues = page.getValues.asScala
        val keys = filterKeys(pageValues.filter(isDataObject).map(_.getName).toSeq)
          .filterNot(f => lastFile.map(_.file).contains(f))
        logger.trace(
          s"[${connectorTaskId.show}] Last file: $lastFile, Prefix: $prefix Page: ${pageValues.map(_.getName)}, Keys: $keys",
        )
        // The pagination marker is derived from the RAW (unfiltered) last page value, not the
        // filtered keys above. GCS pagination uses startOffset(marker.file) to resume, so this
        // still advances past a page consisting entirely of directory markers/zero-byte objects.
        // Deriving the marker from the filtered keys instead (mirroring S3's processAsKey) would
        // yield no marker for an all-filtered page, stalling pagination on that page forever.
        pageValues
          .lastOption
          .map(value =>
            ListOfKeysResponse[GCPStorageFileMetadata](
              bucket,
              prefix,
              keys,
              GCPStorageFileMetadata(value.getName, value.getCreateTimeOffsetDateTime.toInstant),
            ),
          ).asRight
    }

  }

  override def seekToFile(
    bucket:       String,
    fileName:     String,
    lastModified: Option[Instant],
  ): Option[GCPStorageFileMetadata] =
    lastModified
      .map(lmValue => GCPStorageFileMetadata(fileName, lmValue))
      .orElse(getMetadata(bucket, fileName).map(oMeta => GCPStorageFileMetadata(fileName, oMeta.lastModified)).toOption)

  /**
   * Gets the system name for use in log messages.
   *
   * @return
   */
  override def system(): String = "GCP Storage"

  /**
   * Moves an object with a copy and a delete.
   *
   * The copy is sent first, with preconditions that hold only on the normal path: the source is at
   * the recorded generation (when `maybeEtag` holds one; anything that is not a number means no
   * source check, as before) and the destination does not exist. Then the source is deleted. That
   * is two requests and no metadata read.
   *
   * GCS does not say which precondition a 412 failed, so a 404 or 412 from the copy runs
   * [[moveWithLookups]], the lookup-based move that settles replays: source gone with the
   * destination present is success, both missing is an error, an existing destination is
   * overwritten at its current generation.
   *
   * The delete is a separate step and never falls back: once the copy has landed, a failed delete
   * is returned as an error. It is unconditional, as it always was. A delete conditional on the
   * source generation would fail if something replaced the source after the copy, and the
   * recovery replay would then copy the replacement over the final object.
   */
  override def mvFile(
    oldBucket: String,
    oldPath:   String,
    newBucket: String,
    newPath:   String,
    maybeEtag: Option[String],
  ): Either[FileMoveError, Unit] = {
    val expectedGen = maybeEtag.flatMap(_.toLongOption)

    // A rewrite can need several calls, and copy() returns after the first: block until the
    // destination is committed before deleting the source. The request is built inside the Try so
    // that an invalid path is returned as a FileMoveError, not thrown.
    Try {
      val sourceBlobId = BlobId.of(oldBucket, oldPath)
      val source       = Storage.CopyRequest.newBuilder().setSource(sourceBlobId)
      val request = expectedGen
        .fold(source)(generation => source.setSourceOptions(BlobSourceOption.generationMatch(generation)))
        .setTarget(BlobId.of(newBucket, newPath), BlobTargetOption.doesNotExist())
        .build()
      storage.copy(request).getResult()
      sourceBlobId
    } match {
      case Failure(se: StorageException) if se.getCode == 404 || se.getCode == 412 =>
        logger.debug(
          s"[{}] mvFile: copy {}/{} -> {}/{} refused with {}; resolving with lookups",
          connectorTaskId.show,
          oldBucket,
          oldPath,
          newBucket,
          newPath,
          se.getCode,
        )
        moveWithLookups(oldBucket, oldPath, newBucket, newPath, expectedGen)
      case Failure(ex) =>
        FileMoveError(ex, oldPath, newPath).asLeft
      case Success(sourceBlobId) =>
        Try(storage.delete(sourceBlobId)).toEither.leftMap(FileMoveError(_, oldPath, newPath)).void
    }
  }

  /**
   * Reads the source and the destination, then copies and deletes. Handles the replays: a source
   * that is gone with the destination present is success; both missing is an error.
   *
   * When the source is found at a generation other than `expectedGen`, something outside the
   * commit chain rewrote it (the sink never writes a temp name twice). That is logged at WARN and
   * the current source is moved, as before.
   */
  private def moveWithLookups(
    oldBucket:   String,
    oldPath:     String,
    newBucket:   String,
    newPath:     String,
    expectedGen: Option[Long],
  ): Either[FileMoveError, Unit] = {
    val sourceBlobId = BlobId.of(oldBucket, oldPath)
    val sourceBlob   = Try(storage.get(sourceBlobId)).map(Option(_)).map(_.filter(_.exists()))
    sourceBlob match {
      case Success(None) =>
        // Source is gone. If the destination is present, a previous mvFile already
        // completed and this is a legitimate idempotent replay (e.g. pending-state
        // recovery); returning Right is safe. If the destination is also missing,
        // returning Right would silently clear the pending pipeline without ever
        // writing the final object -> data loss. Return Left so the caller fails
        // loudly.
        val destinationBlob = Try(storage.get(BlobId.of(newBucket, newPath))).map(Option(_)).map(_.filter(_.exists()))
        destinationBlob match {
          case Success(Some(_)) =>
            logger.warn(
              "Object ({}/{}) missing but destination ({}/{}) exists; treating mvFile as idempotent success",
              oldBucket,
              oldPath,
              newBucket,
              newPath,
            )
            ().asRight
          case Success(None) =>
            logger.error(
              "mvFile: both source ({}/{}) and destination ({}/{}) are missing; cannot complete move",
              oldBucket,
              oldPath,
              newBucket,
              newPath,
            )
            FileMoveError(
              new IllegalStateException(
                s"Source $oldBucket/$oldPath and destination $newBucket/$newPath both missing",
              ),
              oldPath,
              newPath,
            ).asLeft
          case Failure(ex) =>
            logger.error("mvFile: failed to verify destination ({}/{}): {}", newBucket, newPath, ex)
            FileMoveError(ex, oldPath, newPath).asLeft
        }
      case Failure(ex) =>
        logger.error("Object ({}/{}) could not be retrieved", ex)
        FileMoveError(ex, oldPath, newPath).asLeft
      case Success(Some(blob: Blob)) =>
        warnOnGenerationMismatch(oldBucket, oldPath, newBucket, newPath, expectedGen, blob)
        Try {
          val destinationBlobId = BlobId.of(newBucket, newPath)
          val destinationBlob   = Option(storage.get(newBucket, newPath))
          val precondition: Storage.BlobTargetOption = decideMovePrecondition(destinationBlob)

          val copyWriter = storage.copy(
            Storage.CopyRequest.newBuilder()
              .setSource(sourceBlobId)
              .setTarget(destinationBlobId, precondition)
              .build(),
          )
          // A rewrite can need several calls (e.g. a location, storage class or encryption key
          // change), and copy() returns after the first. Block until the destination is
          // committed: deleting the source earlier loses the data.
          copyWriter.getResult()

          // Delete the original blob to complete the move operation
          storage.delete(sourceBlobId)
        }.toEither.leftMap(FileMoveError(_, oldPath, newPath)).void
    }
  }

  private def warnOnGenerationMismatch(
    oldBucket:   String,
    oldPath:     String,
    newBucket:   String,
    newPath:     String,
    expectedGen: Option[Long],
    source:      Blob,
  ): Unit =
    for {
      recorded <- expectedGen
      found    <- Option(source.getGeneration).map(_.longValue())
      if found != recorded
    } logger.warn(
      "mvFile: source generation differs from the recorded one; copying the current source " +
        s"(source=$oldBucket/$oldPath recorded=$recorded found=$found destination=$newBucket/$newPath)",
    )

  /**
   * Decides the precondition for moving a blob based on the existence of the destination blob.
   *
   * @param destinationBlob An optional Blob object representing the destination blob.
   * @return A Storage.BlobTargetOption indicating the precondition for the move operation.
   *         If the destination blob does not exist, returns Storage.BlobTargetOption.doesNotExist().
   *         If the destination blob exists, returns Storage.BlobTargetOption.generationMatch() with the blob's generation.
   */
  private def decideMovePrecondition(destinationBlob: Option[Blob]): Storage.BlobTargetOption =
    destinationBlob match {
      case None =>
        Storage.BlobTargetOption.doesNotExist()
      case Some(blob) =>
        Storage.BlobTargetOption.generationMatch(blob.getGeneration)
    }

  override def createDirectoryIfNotExists(bucket: String, path: String): Either[FileCreateError, Unit] = ().asRight

  override def getBlobAsStringAndEtag(bucket: String, path: String): Either[FileLoadError, (String, String)] =
    usingBlob[(String, String)](bucket, path) {
      case Some(blob) =>
        (new String(blob.getContent()), blob.getGeneration.toString)
      case None =>
        throw new StorageException(404, "No/null blob found (file doesn't exist?)")
    }

  override def deleteFile(bucket: String, file: String, eTag: String): Either[FileDeleteError, Unit] =
    DeletePreconditionFailedException.toDeleteFileResult(file, eTag, deleteBlobIfGenerationMatch(bucket, file, eTag))

  /**
   * One `StorageBatch` per call, with one `delete(blobId, ifGenerationMatch)` queued per object. The
   * token is the generation `getBlobAsObject` and `writeBlobToFile` report; an object whose token is
   * not a generation fails and is not queued.
   *
   * The SDK sends the batch as HTTP batch requests of up to 100 deletes, one after another. The GC
   * drain hands GCS at most `conditionalDeleteMaxObjects` (100) per call, so each call is one
   * request and its reclaim filter runs right before each request.
   *
   * Outcomes are read per handle, in input order, so a submit that fails partway keeps every
   * completed result; only the objects with no result fail with the submit error. A batch submit is
   * not run under the SDK's retry algorithm: a failed object is reported `Failed` and the GC retries
   * it later.
   */
  override def deleteFilesIfMatch(bucket: String, files: Seq[ConditionalDelete]): Seq[DeleteOutcome] = {
    val parsed = files.map(f => parseGeneration(f.path, f.eTag).map(f.path -> _))
    val valid  = parsed.collect { case Right(pathAndGeneration) => pathAndGeneration }
    val batchOutcomes =
      if (valid.isEmpty) Iterator.empty[DeleteOutcome] else deleteInOneBatch(bucket, valid).iterator
    parsed.map {
      case Left(malformed) => malformed
      case Right(_)        => batchOutcomes.next()
    }
  }

  /**
   * One HTTP batch request's worth: a call of up to this many objects is one request (see
   * `deleteFilesIfMatch`).
   */
  override def conditionalDeleteMaxObjects: Int = GCPStorageStorageInterface.MaxDeletesPerBatchRequest

  /** Queues every object, submits once, and returns one outcome per object, in order. Never throws. */
  private def deleteInOneBatch(bucket: String, objects: Seq[(String, Long)]): Seq[DeleteOutcome] =
    Try {
      val batch = storage.batch()
      val handles = objects.map {
        case (path, gen) => batch.delete(BlobId.of(bucket, path), BlobSourceOption.generationMatch(gen))
      }
      batch -> handles
    } match {
      case Failure(ex) =>
        logger.error(
          s"[{}] Failed to open or fill a batch of {} conditional deletes for bucket {}",
          connectorTaskId.show,
          objects.size,
          bucket,
          ex,
        )
        objects.map { case (path, _) => DeleteOutcome.Failed(FileDeleteError(ex, path)) }
      case Success((batch, handles)) =>
        val submitError = Try(batch.submit()).failed.toOption
        submitError.foreach { ex =>
          logger.error(s"[{}] Failed to submit {} conditional deletes to bucket {}",
                       connectorTaskId.show,
                       objects.size,
                       bucket,
                       ex,
          )
        }
        handles.zip(objects).map {
          case (handle, (path, _)) if handle.completed() =>
            toDeleteOutcome(bucket, path, Try(handle.get().booleanValue()))
          case (_, (path, _)) =>
            val ex = submitError.getOrElse(new IllegalStateException("no result reported for the delete"))
            DeleteOutcome.Failed(FileDeleteError(ex, path))
        }
    }

  private def deleteBlobIfGenerationMatch(bucket: String, file: String, generation: String): DeleteOutcome =
    parseGeneration(file, generation) match {
      case Left(malformed) => malformed
      case Right(gen) =>
        toDeleteOutcome(bucket,
                        file,
                        Try(storage.delete(BlobId.of(bucket, file), BlobSourceOption.generationMatch(gen))),
        )
    }

  private def parseGeneration(file: String, generation: String): Either[DeleteOutcome, Long] =
    Try(generation.toLong).toEither.leftMap { ex =>
      DeleteOutcome.Failed(FileDeleteError(new IllegalArgumentException(s"not a generation: $generation", ex), file))
    }

  /** Maps one object's own delete result: `false` and a 404 mean missing, a 412 means the generation moved on. */
  private def toDeleteOutcome(bucket: String, file: String, result: Try[Boolean]): DeleteOutcome =
    result match {
      case Success(true)  => DeleteOutcome.Deleted
      case Success(false) => DeleteOutcome.NotFound
      case Failure(ex: StorageException) if ex.getCode == 412 => DeleteOutcome.PreconditionFailed
      case Failure(ex: StorageException) if ex.getCode == 404 => DeleteOutcome.NotFound
      case Failure(ex) =>
        logger.error(s"[{}] Failed to delete file {} from bucket {}", connectorTaskId.show, file, bucket, ex)
        DeleteOutcome.Failed(FileDeleteError(ex, file))
    }

  /**
   * Updates the lastModified timestamp of a file by copying it to itself.
   * Uses the GCS copy (rewrite) operation to update the timestamp.
   *
   * The rewrite is pinned to the generation read before it starts, on both the source and the
   * target (`generationMatch`). A newer upload that lands while the rewrite runs makes the touch
   * fail instead of being overwritten by the older bytes: 412, or 404 on a bucket without object
   * versioning, where the pinned generation no longer exists. The newer upload already has a fresh
   * timestamp, so it needs no touch.
   *
   * @param bucket The name of the GCS bucket.
   * @param path The path of the file to touch.
   * @return Either a FileTouchError if the file is gone or the rewrite failed, or Unit once the
   *         rewrite has completed.
   */
  override def touchFile(bucket: String, path: String): Either[FileTouchError, Unit] =
    Try {
      val blobId = BlobId.of(bucket, path)
      val current = Option(storage.get(blobId))
        .getOrElse(throw new IllegalStateException(s"Cannot touch $bucket/$path: the object does not exist"))
      val generation = current.getGeneration.longValue()
      val copyWriter = storage.copy(
        Storage.CopyRequest.newBuilder()
          .setSource(BlobId.of(bucket, path, generation))
          .setTarget(blobId, Storage.BlobTargetOption.generationMatch(generation))
          .build(),
      )
      // A rewrite can need several calls, and copy() returns after the first.
      copyWriter.getResult()
      logger.debug(s"[${connectorTaskId.show}] Touched file $bucket/$path to update lastModified timestamp")
    }.toEither.leftMap(ex => FileTouchError(ex, path)).void

}

object GCPStorageStorageInterface {

  /**
   * The most operations the SDK puts in one HTTP batch request (`HttpStorageRpc` `MAX_BATCH_SIZE`,
   * private in the SDK). A larger `StorageBatch` goes out as several requests, one after another.
   */
  val MaxDeletesPerBatchRequest: Int = 100
}
