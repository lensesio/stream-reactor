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
package io.lenses.streamreactor.connect.cloud.common.storage

import cats.implicits.toBifunctorOps
import io.circe.Decoder
import io.circe.Encoder
import io.circe.parser.decode
import io.lenses.streamreactor.connect.cloud.common.config.ObjectMetadata
import io.lenses.streamreactor.connect.cloud.common.model.UploadableFile
import io.lenses.streamreactor.connect.cloud.common.model.UploadableString
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectProtection
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectWithETag

import java.io.InputStream
import java.time.Instant

trait StorageInterface[SM <: FileMetadata] extends ResultProcessors {

  /**
   * Gets the system name for use in log messages.
   * @return
   */
  def system(): String

  def uploadFile(source: UploadableFile, bucket: String, path: String): Either[UploadError, String]

  def close(): Unit

  /**
   * Checks whether an object exists at exactly the given key in the specified bucket.
   *
   * This is an **exact-key** check, not a prefix/directory check. It returns `true` only if
   * an object whose key is literally equal to `path` exists in `bucket`. It will return `false`
   * if there is no object at that exact key, even if objects whose keys start with `path` exist
   * (i.e., "virtual directory" children are not considered).
   *
   * All backend implementations (S3, GCS, Azure Data Lake) share this exact-key semantic:
   *   - S3: `HeadObject` on the exact key
   *   - GCS: `BlobId.of(bucket, path)` lookup
   *   - Azure: `DataLakeFileClient(path).exists()`
   *
   * Callers that need to check whether a "directory" or path prefix contains any objects should
   * use `listKeysRecursive` or `list` with the desired prefix instead.
   *
   * @param bucket the bucket (or container/filesystem) to check
   * @param path   the exact object key to check for existence
   * @return `Right(true)` if the object exists, `Right(false)` if it does not,
   *         or `Left(PathError)` if the check fails due to a storage error
   */
  def pathExists(bucket: String, path: String): Either[PathError, Boolean]

  def list(
    bucket:     String,
    prefix:     Option[String],
    lastFile:   Option[SM],
    numResults: Int,
  ): Either[FileListError, Option[ListOfKeysResponse[SM]]]

  def listFileMetaRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfMetadataResponse[SM]]]

  def listKeysRecursive(
    bucket: String,
    prefix: Option[String],
  ): Either[FileListError, Option[ListOfKeysResponse[SM]]]

  def seekToFile(
    bucket:       String,
    fileName:     String,
    lastModified: Option[Instant],
  ): Option[SM]

  def getBlob(bucket: String, path: String): Either[FileLoadError, InputStream]

  def getBlobAsString(bucket: String, path: String): Either[FileLoadError, String]

  def getBlobAsObject[O](
    bucket: String,
    path:   String,
  )(
    implicit
    decoder: Decoder[O],
  ): Either[FileLoadError, ObjectWithETag[O]] =
    for {
      (s, eTag) <- getBlobAsStringAndEtag(bucket, path)
      // Short-circuit on literal empty body before invoking the decoder.
      // A length-0 response cannot carry committed state (the serialiser produces
      // at minimum ~40 bytes for any non-null IndexFile), so this is the residue of
      // Bug B's non-atomic write between createFile (step 1) and flush (step 3).
      // EmptyFileError carries the eTag so callers can issue a setIfMatch(eTag)
      // conditional overwrite (ObjectWithETag) rather than a no-overwrite create
      // (NoOverwriteExistingObject), which would always 412 against the existing file.
      // Non-zero corrupt JSON keeps today's GeneralFileLoadError behaviour because we
      // cannot prove the file was content-free.
      decoded <-
        if (s.length == 0) Left(EmptyFileError(path, eTag))
        else decode[O](s).leftMap(e => GeneralFileLoadError(e, path))
    } yield {
      ObjectWithETag[O](decoded, eTag)
    }

  def writeBlobToFile[O](
    bucket:           String,
    path:             String,
    objectProtection: ObjectProtection[O],
  )(
    implicit
    encoder: Encoder[O],
  ): Either[UploadError, ObjectWithETag[O]]

  def getBlobAsStringAndEtag(bucket: String, path: String): Either[FileLoadError, (String, String)]

  def getMetadata(bucket: String, path: String): Either[FileLoadError, ObjectMetadata]

  def writeStringToFile(bucket: String, path: String, data: UploadableString): Either[UploadError, Unit]

  /**
   * Deletes every path unconditionally. A path that does not exist is not an error. What a
   * large call does is store-specific: S3 with batch delete sends one `DeleteObjects` of up to
   * 1000 paths and refuses a larger call with a `Left` without sending it; GCS splits it into
   * HTTP batch requests of up to 100; Azure and S3 with separate deletes send one request per
   * path.
   */
  def deleteFiles(bucket: String, files: Seq[String]): Either[FileDeleteError, Unit]

  /**
   * Deletes a legacy commit chain's temp upload. A missing object is success. GCS and ADLS delete only
   * while `file` is at the version `eTag` names (another version is a `Left` carrying a
   * [[DeletePreconditionFailedException]]); S3 deletes by path, since the temp path is unique per
   * commit attempt and some S3-compatible stores reject `If-Match` on a delete. Lock files must
   * never go through this call: use [[deleteFilesIfMatch]], which is conditional on every backend.
   */
  def deleteFile(bucket: String, file: String, eTag: String): Either[FileDeleteError, Unit]

  /**
   * Deletes each object only while it is at the version its token names, and reports what happened
   * to each: one outcome per input, in input order. Never throws for a per-object failure; a request
   * that fails as a whole reports `Failed` for every object it covered.
   */
  def deleteFilesIfMatch(bucket: String, files: Seq[ConditionalDelete]): Seq[DeleteOutcome]

  /**
   * The most objects, with distinct paths, that one [[deleteFilesIfMatch]] call sends as a single
   * storage request. At least 1; 1 means the store sends one request per object. A caller that must
   * re-check something right before every storage request hands the store at most this many objects
   * per call, each path at most once. What a larger call does is store-specific: GCS splits it into
   * several requests, sent one after another with no chance for the caller to re-check between them;
   * S3 with batch delete on sends one `DeleteObjects`, which S3 rejects above 1000 keys, so every
   * object in it fails. A call that repeats a path is also store-specific: S3 then sends one
   * request per object.
   */
  def conditionalDeleteMaxObjects: Int

  def mvFile(
    oldBucket: String,
    oldPath:   String,
    newBucket: String,
    newPath:   String,
    maybeEtag: Option[String],
  ): Either[FileMoveError, Unit]

  /**
   * Creates a directory if it does not already exist.
   *
   * @param bucket The name of the bucket where the directory should be created.
   * @param path The path of the directory to create.
   * @return Either a FileCreateError if the directory creation failed, or Unit if the directory was created successfully or already exists.
   */
  def createDirectoryIfNotExists(bucket: String, path: String): Either[FileCreateError, Unit]

  /**
   * Updates the lastModified timestamp of a file by copying it to itself.
   * This is used to "touch" late-arrival files so they appear after the watermark.
   *
   * @param bucket The name of the bucket where the file is located.
   * @param path The path of the file to touch.
   * @return Either a FileTouchError if the operation failed, or Unit if successful.
   */
  def touchFile(bucket: String, path: String): Either[FileTouchError, Unit]
}
