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
package io.lenses.streamreactor.connect.aws.s3.storage

import cats.implicits._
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
import io.lenses.streamreactor.connect.cloud.common.storage.ListResponse
import io.lenses.streamreactor.connect.cloud.common.storage.PathError
import io.lenses.streamreactor.connect.cloud.common.storage.StorageInterface
import io.lenses.streamreactor.connect.cloud.common.storage.UploadError
import io.lenses.streamreactor.connect.cloud.common.storage.UploadFailedError
import org.apache.commons.io.IOUtils
import software.amazon.awssdk.core.ResponseInputStream
import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.NoSuchKeyException
import software.amazon.awssdk.services.s3.model._
import io.lenses.streamreactor.connect.cloud.common.storage.FileTouchError

import java.io.InputStream
import java.nio.charset.Charset
import java.time.Instant
import scala.jdk.CollectionConverters.IteratorHasAsScala
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.util.Failure
import scala.util.Success
import scala.util.Try

class AwsS3StorageInterface(
  connectorTaskId: ConnectorTaskId,
  s3Client:        S3Client,
  batchDelete:     Boolean,
  extensionFilter: Option[ExtensionFilter],
) extends StorageInterface[S3FileMetadata]
    with LazyLogging {

  import AwsS3StorageInterface.DeleteObjectsMaxKeys

  override def list(
    bucket:     String,
    prefix:     Option[String],
    lastFile:   Option[S3FileMetadata],
    numResults: Int,
  ): Either[FileListError, Option[ListOfKeysResponse[S3FileMetadata]]] =
    Try {

      val builder = ListObjectsV2Request
        .builder()
        .maxKeys(numResults)
        .bucket(bucket)

      prefix.foreach(builder.prefix)
      lastFile.foreach(lf => builder.startAfter(lf.file))

      val listObjectsV2Response = s3Client.listObjectsV2(builder.build())
      val rawObjects            = listObjectsV2Response.contents().asScala
      val objects = rawObjects
        .filterNot(AwsS3StorageFilter.filterOut)
        .filter(_.size() > 0)
        .filterNot(_.key().endsWith("/"))
        .map(o => S3FileMetadata(o.key(), o.lastModified()))
        .filter(md => extensionFilter.forall(_.filter(md)))

      // The resume marker is the raw last key, not the last kept one: a page where every key is filtered out would
      // otherwise yield no marker, and every later listing would return that same page forever.
      rawObjects.lastOption.map { last =>
        ListOfKeysResponse[S3FileMetadata](
          bucket,
          prefix,
          objects.map(_.file).toSeq,
          S3FileMetadata(last.key(), last.lastModified()),
        )
      }

    }.toEither.leftMap {
      ex: Throwable => FileListError(ex, bucket, prefix)
    }

  override def listFileMetaRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfMetadataResponse[S3FileMetadata]]] =
    listRecursive[ListOfMetadataResponse[S3FileMetadata], S3FileMetadata](bucket,
                                                                          prefix,
                                                                          processObjectsAsFileMeta[S3FileMetadata],
    )

  def listKeysRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfKeysResponse[S3FileMetadata]]] =
    listRecursive[ListOfKeysResponse[S3FileMetadata], String](bucket, prefix, processAsKey[S3FileMetadata])

  private def listRecursive[LR <: ListResponse[T, S3FileMetadata], T](
    bucket:    String,
    prefix:    Option[String],
    processFn: (String, Option[String], Seq[S3FileMetadata]) => Option[LR],
  ): Either[FileListError, Option[LR]] = {
    logger.debug(s"[{}] List path {}:{}", connectorTaskId.show, bucket, prefix)
    Try {
      val options = ListObjectsV2Request
        .builder()
        .bucket(bucket)
        .prefix(prefix.getOrElse(""))
        .build()

      val pagReq = s3Client.listObjectsV2Paginator(options)

      processFn(
        bucket,
        prefix,
        pagReq.iterator().asScala.flatMap(
          _.contents().asScala.filterNot(AwsS3StorageFilter.filterOut)
            .filter(_.size() > 0)
            .filterNot(_.key().endsWith("/"))
            .toSeq.map(o => S3FileMetadata(o.key(), o.lastModified())).filter(md =>
              extensionFilter.forall(_.filter(md)),
            ),
        ).toSeq,
      )
    }.toEither.leftMap {
      ex: Throwable => FileListError(ex, bucket, prefix)
    }
  }

  override def uploadFile(source: UploadableFile, bucket: String, path: String): Either[UploadError, String] = {
    logger.debug(s"[{}] AWS Uploading file from local {} to s3 {}:{}", connectorTaskId.show, source, bucket, path)
    for {
      file <- source.validate.toEither
      eTag <- Try {
        val putObjectResponse = s3Client.putObject(PutObjectRequest.builder()
                                                     .bucket(bucket)
                                                     .key(path)
                                                     .ifNoneMatch("*")
                                                     .checksumAlgorithm(ChecksumAlgorithm.CRC32)
                                                     .contentLength(file.length())
                                                     .build(),
                                                   file.toPath,
        )
        logger.debug(s"[{}] Completed upload from local {} to s3 {}:{}", connectorTaskId.show, source, bucket, path)
        putObjectResponse.eTag()
      }.toEither.leftMap { ex: Throwable =>
        logger.error(s"[{}] Failed upload from local {} to s3 {}:{}", connectorTaskId.show, source, bucket, path, ex)
        UploadFailedError(ex, source.file)
      }
    } yield eTag
  }

  override def pathExists(bucket: String, path: String): Either[PathError, Boolean] = {

    logger.debug(s"[{}] Path exists? {}:{}", connectorTaskId.show, bucket, path)

    Try(
      s3Client.headObject(
        HeadObjectRequest.builder().bucket(bucket).key(path).build(),
      ),
    ).toEither match {
      case Left(ex) if isNotFound(ex) => false.asRight
      case Left(other)                => PathError(other, path).asLeft
      case Right(_)                   => true.asRight
    }
  }

  private def isNotFound(ex: Throwable): Boolean = ex match {
    case _:  NoSuchKeyException                    => true
    case s3: S3Exception if s3.statusCode() == 404 => true
    case _ => false
  }

  private def getBlobInner(bucket: String, path: String): ResponseInputStream[GetObjectResponse] = {
    val request = GetObjectRequest
      .builder()
      .bucket(bucket)
      .key(path)
      .build()
    s3Client
      .getObject(
        request,
      )
  }

  override def getBlob(bucket: String, path: String): Either[FileLoadError, InputStream] =
    Try(getBlobInner(bucket, path)).toEither.leftMap {
      case noSuchKey: NoSuchKeyException =>
        FileNotFoundError(noSuchKey, path)
      case other =>
        GeneralFileLoadError(other, path)
    }

  private def getBlobAndEtag(bucket: String, path: String): Either[FileLoadError, (InputStream, String)] =
    Try(getBlobInner(bucket, path)).toEither.leftMap {
      case noSuchKey: NoSuchKeyException =>
        FileNotFoundError(noSuchKey, path)
      case other =>
        GeneralFileLoadError(other, path)
    }.map(is => (is, is.response().eTag()))

  override def getMetadata(bucket: String, path: String): Either[FileLoadError, ObjectMetadata] =
    Try {
      val response = s3Client
        .headObject(
          HeadObjectRequest
            .builder()
            .bucket(bucket)
            .key(path)
            .build(),
        )
      ObjectMetadata(response.contentLength(), response.lastModified())
    }.toEither.leftMap {
      case noSuchKey: NoSuchKeyException =>
        FileNotFoundError(noSuchKey, path)
      case other =>
        GeneralFileLoadError(other, path)
    }

  override def close(): Unit = s3Client.close()

  private def deleteObjectsRequest(bucket: String, objects: Seq[ObjectIdentifier]): DeleteObjectsRequest =
    DeleteObjectsRequest
      .builder()
      .bucket(bucket)
      .delete(Delete.builder().objects(objects: _*).quiet(false).build())
      .build()

  /**
   * One `DeleteObjects` call. S3 answers 200 even when some keys fail, listing them in `errors()`,
   * so those are read: a `NoSuchKey` entry is success (the key is gone), any other entry fails the
   * call.
   */
  private def batchDeleteFiles(bucket: String, files: Seq[String]): Either[FileDeleteError, Unit] =
    Try {
      s3Client.deleteObjects(deleteObjectsRequest(bucket, files.map(f => ObjectIdentifier.builder().key(f).build())))
    } match {
      case Failure(ex) => FileDeleteError(ex, files.mkString(" - ")).asLeft
      case Success(response) =>
        val failed = response.errors().asScala.filterNot(e => NoSuchKeyCode == e.code())
        if (failed.isEmpty) ().asRight
        else
          FileDeleteError(
            new IllegalStateException(
              s"DeleteObjects failed for ${failed.size} of ${files.size} key(s): " +
                failed.map(e => s"${e.key()} (${e.code()}: ${e.message()})").mkString(", "),
            ),
            failed.map(_.key()).mkString(" - "),
          ).asLeft
    }

  /**
   * Deletes by path; the token is not sent. The only caller is the last step of a legacy commit chain, which
   * removes the chain's temp upload. That path carries a fresh UUID per commit attempt, so nothing
   * else ever writes it and a version check protects nothing. Some S3-compatible stores reject
   * `If-Match` on `DeleteObject` outright, which would leave the chain stuck on its delete step.
   * Lock files are never deleted here: GC, the sweep and the legacy purge use `deleteFilesIfMatch`.
   */
  override def deleteFile(bucket: String, file: String, eTag: String): Either[FileDeleteError, Unit] =
    Try {
      s3Client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(file).build())
    } match {
      case Success(_)                    => ().asRight
      case Failure(ex) if isNotFound(ex) => ().asRight
      case Failure(ex)                   => FileDeleteError(ex, file).asLeft
    }

  /**
   * Conditional deletes: `If-Match` on `DeleteObject`, or the per-object `ETag` of `DeleteObjects`
   * when batch delete is on. A store that silently ignores the condition (some S3-compatible ones)
   * deletes by path, as before this method existed.
   */
  override def deleteFilesIfMatch(bucket: String, files: Seq[ConditionalDelete]): Seq[DeleteOutcome] =
    if (files.isEmpty) Seq.empty
    // A batch reports outcomes by key, so a key given twice (with different tokens) is ambiguous.
    else if (!batchDelete || files.map(_.path).distinct.size != files.size)
      files.map(f => deleteObjectIfMatch(bucket, f.path, f.eTag))
    else batchDeleteFilesIfMatch(bucket, files)

  /** Up to 1000 keys per `DeleteObjects` request when batch delete is on; one `DeleteObject` per object otherwise. */
  override def conditionalDeleteMaxObjects: Int = if (batchDelete) DeleteObjectsMaxKeys else 1

  private def deleteObjectIfMatch(bucket: String, file: String, eTag: String): DeleteOutcome =
    Try {
      s3Client.deleteObject(DeleteObjectRequest.builder().bucket(bucket).key(file).ifMatch(eTag).build())
    } match {
      case Success(_)                              => DeleteOutcome.Deleted
      case Failure(ex) if isPreconditionFailed(ex) => DeleteOutcome.PreconditionFailed
      case Failure(ex) if isNotFound(ex)           => DeleteOutcome.NotFound
      case Failure(ex)                             => DeleteOutcome.Failed(FileDeleteError(ex, file))
    }

  private def batchDeleteFilesIfMatch(bucket: String, files: Seq[ConditionalDelete]): Seq[DeleteOutcome] =
    Try {
      s3Client.deleteObjects(
        deleteObjectsRequest(bucket, files.map(f => ObjectIdentifier.builder().key(f.path).eTag(f.eTag).build())),
      )
    } match {
      case Failure(ex) =>
        val error = FileDeleteError(ex, files.map(_.path).mkString(" - "))
        files.map(_ => DeleteOutcome.Failed(error))
      case Success(response) =>
        val deleted = response.deleted().asScala.map(_.key()).toSet
        val errors  = response.errors().asScala.map(e => e.key() -> e).toMap
        files.map { f =>
          errors.get(f.path) match {
            case Some(e) if PreconditionFailedCode == e.code() => DeleteOutcome.PreconditionFailed
            case Some(e) if NoSuchKeyCode == e.code()          => DeleteOutcome.NotFound
            case Some(e) =>
              DeleteOutcome.Failed(
                FileDeleteError(new IllegalStateException(s"DeleteObjects: ${e.code()}: ${e.message()}"), f.path),
              )
            case None if deleted.contains(f.path) => DeleteOutcome.Deleted
            case None =>
              DeleteOutcome.Failed(
                FileDeleteError(new IllegalStateException("DeleteObjects reported no outcome for the key"), f.path),
              )
          }
        }
    }

  private def isPreconditionFailed(ex: Throwable): Boolean = ex match {
    case s3: S3Exception =>
      s3.statusCode() == 412 || Option(s3.awsErrorDetails()).exists(d => PreconditionFailedCode == d.errorCode())
    case _ => false
  }

  private val NoSuchKeyCode          = "NoSuchKey"
  private val PreconditionFailedCode = "PreconditionFailed"

  private def loopDeleteFiles(bucket: String, files: Seq[String]): Either[FileDeleteError, Unit] = Try {
    for (f <- files) {
      s3Client.deleteObject(
        DeleteObjectRequest
          .builder()
          .bucket(bucket)
          .key(f)
          .build(),
      )
    }
  } match {
    case Failure(ex) => FileDeleteError(ex, files.mkString(" - ")).asLeft
    case Success(_)  => ().asRight
  }

  /**
   * With batch delete on, the paths go out as one `DeleteObjects` request; more than
   * [[AwsS3StorageInterface.DeleteObjectsMaxKeys]] paths is refused with a `Left` before
   * anything is sent, so callers must chunk. The sink's GC drain and batch sweep chunk at
   * `gc.batch.size`, which the S3 sink config lowers to that limit when batch delete is on.
   * With batch delete off, one `DeleteObject` is sent per path, with no limit.
   */
  override def deleteFiles(bucket: String, files: Seq[String]): Either[FileDeleteError, Unit] =
    if (files.isEmpty) {
      ().asRight
    } else if (!batchDelete) {
      loopDeleteFiles(bucket, files)
    } else if (files.size > DeleteObjectsMaxKeys) {
      FileDeleteError(
        new IllegalArgumentException(
          s"DeleteObjects accepts at most $DeleteObjectsMaxKeys keys; got ${files.size}. " +
            s"Split the call into chunks of $DeleteObjectsMaxKeys or fewer.",
        ),
        s"${files.size} paths, first ${files.head}",
      ).asLeft
    } else {
      batchDeleteFiles(bucket, files)
    }

  override def getBlobAsString(bucket: String, path: String): Either[FileLoadError, String] =
    getBlob(bucket, path).flatMap { blob =>
      Try(
        IOUtils.toString(blob, Charset.forName("UTF-8")),
      ).toEither.leftMap {
        case noSuchKey: NoSuchKeyException =>
          FileNotFoundError(noSuchKey, path)
        case other =>
          GeneralFileLoadError(other, path)
      }
    }

  override def getBlobAsStringAndEtag(bucket: String, path: String): Either[FileLoadError, (String, String)] =
    getBlobAndEtag(bucket, path).flatMap {
      case (blob, eTag) =>
        Try(
          (IOUtils.toString(blob, Charset.forName("UTF-8")), eTag),
        ).toEither.leftMap {
          case noSuchKey: NoSuchKeyException =>
            FileNotFoundError(noSuchKey, path)
          case other =>
            GeneralFileLoadError(other, path)
        }
    }

  override def writeStringToFile(bucket: String, path: String, data: UploadableString): Either[UploadError, Unit] = {

    logger.debug(s"[{}] Uploading file from string ({}) to s3 {}:{}", connectorTaskId.show, data.data, bucket, path)

    val content = data.data
    val putObjectReqBuilder = PutObjectRequest
      .builder()
      .bucket(bucket)
      .key(path)
      .checksumAlgorithm(ChecksumAlgorithm.CRC32)
      .contentLength(content.length.toLong)

    Try {
      s3Client.putObject(
        putObjectReqBuilder.build(),
        RequestBody.fromString(content, Charset.forName("UTF-8")),
      )
      logger.debug(s"[{}] Completed upload from data string ({}) to s3 {}:{}",
                   connectorTaskId.show,
                   content,
                   bucket,
                   path,
      )

    }.toEither
      .leftMap {
        ex =>
          logger.error(s"[{}] Failed upload from json object ({}) to s3 {}:{}",
                       connectorTaskId.show,
                       content,
                       bucket,
                       path,
                       ex,
          )
          FileCreateError(ex, content)
      }
  }

  override def writeBlobToFile[O](
    bucket:           String,
    path:             String,
    objectProtection: ObjectProtection[O],
  )(
    implicit
    encoder: Encoder[O],
  ): Either[UploadError, ObjectWithETag[O]] = {
    logger.debug(
      s"[{}] Uploading file from json object ({}) to s3 {}:{}",
      connectorTaskId.show,
      objectProtection.wrappedObject,
      bucket,
      path,
    )

    val content = objectProtection.wrappedObject.asJson.noSpaces
    val putObjectReqBuilder = PutObjectRequest
      .builder()
      .bucket(bucket)
      .key(path)
      .checksumAlgorithm(ChecksumAlgorithm.CRC32)
      .contentLength(content.length.toLong)
    objectProtection match {
      case NoOverwriteExistingObject(_) => putObjectReqBuilder.ifNoneMatch("*")
      case ObjectWithETag(_, eTag)      => putObjectReqBuilder.ifMatch(eTag)
      case _                            =>
    }
    Try {
      val putResponse = s3Client.putObject(
        putObjectReqBuilder.build(),
        RequestBody.fromString(content, Charset.forName("UTF-8")),
      )
      logger.debug(s"[{}] Completed upload from data string ({}) to s3 {}:{}",
                   connectorTaskId.show,
                   content,
                   bucket,
                   path,
      )
      new ObjectWithETag[O](objectProtection.wrappedObject, putResponse.eTag())
    }.toEither
      .leftMap {
        // NoOverwriteExistingObject lost the create race: the object already exists, so the
        // ifNoneMatch("*") precondition fails with PreconditionFailed. Recoverable — the caller
        // re-reads and adopts the lock. Scoped to NoOverwrite: an ObjectWithETag ifMatch
        // mismatch also surfaces as PreconditionFailed but is the zombie-fencing signal and
        // MUST stay fatal. Mirrors the recovery clause in createDirectoryIfNotExists.
        case ex: S3Exception
            if objectProtection.isInstanceOf[NoOverwriteExistingObject[_]] &&
              "PreconditionFailed".equals(ex.awsErrorDetails().errorCode()) =>
          logger.info(s"[{}] Lost no-overwrite create race uploading to s3 {}:{}", connectorTaskId.show, bucket, path)
          NonOverwriteFileExistsError(ex, path)
        case ex =>
          logger.error(s"[{}] Failed upload from json object ({}) to s3 {}:{}",
                       connectorTaskId.show,
                       content,
                       bucket,
                       path,
                       ex,
          )
          FileCreateError(ex, content)
      }
  }

  override def seekToFile(bucket: String, fileName: String, lastModified: Option[Instant]): Option[S3FileMetadata] =
    lastModified
      .map(lmValue => S3FileMetadata(fileName, lmValue))
      .orElse(getMetadata(bucket, fileName).map(oMeta => S3FileMetadata(fileName, oMeta.lastModified)).toOption)

  /**
   * Gets the system name for use in log messages.
   *
   * @return
   */
  override def system(): String = "S3"

  override def mvFile(
    oldBucket: String,
    oldPath:   String,
    newBucket: String,
    newPath:   String,
    maybeEtag: Option[String],
  ): Either[FileMoveError, Unit] = {
    val headObjectRequest = HeadObjectRequest.builder().bucket(oldBucket).key(oldPath)
    maybeEtag.foreach(headObjectRequest.ifMatch)
    Try(s3Client.headObject(headObjectRequest.build())) match {
      case Failure(ex) if isNotFound(ex) =>
        // Source is gone. This can happen in two legitimate scenarios:
        //   1. A previous mvFile already succeeded (copy + delete-source both ran);
        //      the destination is present and the operation is idempotent -> Right.
        //   2. The source was never created / was externally removed. The destination
        //      is absent and the caller is being asked to copy nothing; returning
        //      Right(()) here used to silently "succeed" and clear the pending
        //      pipeline, producing silent data loss. Instead, return Left so the
        //      CopyOperationProcessor fails loudly.
        val destHead = HeadObjectRequest.builder().bucket(newBucket).key(newPath).build()
        Try(s3Client.headObject(destHead)) match {
          case Success(_) =>
            logger.warn(
              "Object ({}/{}) missing but destination ({}/{}) exists; treating mvFile as idempotent success",
              oldBucket,
              oldPath,
              newBucket,
              newPath,
            )
            ().asRight
          case Failure(ex) if isNotFound(ex) =>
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
      case Success(_) =>
        Try {
          val copyObjectRequest = CopyObjectRequest.builder().sourceKey(oldPath).destinationKey(newPath).sourceBucket(
            oldBucket,
          ).destinationBucket(
            newBucket,
          )
          maybeEtag.foreach(copyObjectRequest.copySourceIfMatch)
          s3Client.copyObject(
            copyObjectRequest.build(),
          )
          val deleteObjectRequest = DeleteObjectRequest.builder().bucket(oldBucket).key(oldPath)
          s3Client.deleteObject(deleteObjectRequest.build())
        }.toEither.leftMap(FileMoveError(_, oldPath, newPath)).void
    }
  }

  /**
   * Creates a directory in the specified S3 bucket if it does not already exist.
   *
   * @param bucket The name of the S3 bucket.
   * @param path The path of the directory to create.
   * @return Either a FileCreateError if the directory could not be created,
   *         or Unit if the directory was created successfully or already exists.
   */
  override def createDirectoryIfNotExists(bucket: String, path: String): Either[FileCreateError, Unit] = Try {
    def ensureEndsWithSlash(input: String): String =
      if (input.endsWith("/")) input else input + "/"

    val putObjectRequest = PutObjectRequest
      .builder()
      .ifNoneMatch("*")
      .bucket(bucket)
      .key(ensureEndsWithSlash(path))
      .checksumAlgorithm(ChecksumAlgorithm.CRC32)
      .contentLength(0)
      .build()

    s3Client.putObject(putObjectRequest, RequestBody.empty())
  }
    .toEither
    .void
    // If the object already exists, the "ifNoneMatch" condition will fail, triggering this recovery clause
    .recover {
      case ex: S3Exception if "PreconditionFailed".equals(ex.awsErrorDetails().errorCode()) =>
        ()
    }
    .leftMap(ex => FileCreateError(ex, "empty object file"))

  /**
   * Updates the lastModified timestamp of a file by copying it to itself.
   * Uses CopyObjectRequest with MetadataDirective.REPLACE to update the timestamp.
   * Preserves existing user-defined metadata and content-type by reading them first.
   *
   * @param bucket The name of the S3 bucket.
   * @param path The path of the file to touch.
   * @return Either a FileTouchError if the operation failed, or Unit if successful.
   */
  override def touchFile(bucket: String, path: String): Either[FileTouchError, Unit] =
    Try {
      // First, retrieve existing metadata to preserve it
      val headRequest = HeadObjectRequest.builder()
        .bucket(bucket)
        .key(path)
        .build()
      val headResponse = s3Client.headObject(headRequest)

      // Build copy request preserving existing metadata and content-type
      val copyRequestBuilder = CopyObjectRequest.builder()
        .sourceBucket(bucket)
        .sourceKey(path)
        .destinationBucket(bucket)
        .destinationKey(path)
        .metadataDirective(MetadataDirective.REPLACE)
        .metadata(headResponse.metadata())

      // Preserve content-type if present
      Option(headResponse.contentType()).foreach(copyRequestBuilder.contentType)

      s3Client.copyObject(copyRequestBuilder.build())
      logger.debug(s"[${connectorTaskId.show}] Touched file $bucket/$path to update lastModified timestamp")
    }.toEither.leftMap(ex => FileTouchError(ex, path)).void

}

object AwsS3StorageInterface {

  // The most keys S3 accepts in one DeleteObjects request.
  val DeleteObjectsMaxKeys: Int = 1000
}
