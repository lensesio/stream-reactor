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

/*
 * Copyright 2017-2023 Lenses.io Ltd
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
import cats.implicits.catsSyntaxOptionId
import cats.data.NonEmptyList
import io.lenses.streamreactor.connect.cloud.common.model.Offset
import io.lenses.streamreactor.connect.cloud.common.model.Topic
import io.lenses.streamreactor.connect.cloud.common.model.TopicPartition
import io.lenses.streamreactor.connect.cloud.common.sink.FatalCloudSinkError
import io.lenses.streamreactor.connect.cloud.common.sink.SinkError
import io.lenses.streamreactor.connect.cloud.common.sink.seek.CopyOperation
import io.lenses.streamreactor.connect.cloud.common.sink.seek.FileOperation
import io.lenses.streamreactor.connect.cloud.common.sink.seek.PendingOperationsProcessors
import io.lenses.streamreactor.connect.cloud.common.sink.seek.PendingState
import com.google.api.gax.paging.Page
import com.google.cloud.ReadChannel
import com.google.cloud.RestorableState
import com.google.cloud.storage.Blob
import com.google.cloud.storage.BlobId
import com.google.cloud.storage.BlobInfo
import com.google.cloud.storage.Storage
import com.google.cloud.storage.Storage.BlobListOption
import com.google.cloud.storage.Storage.BlobTargetOption
import com.google.cloud.storage.StorageException
import io.lenses.streamreactor.connect.cloud.common.config.ConnectorTaskId
import io.lenses.streamreactor.connect.cloud.common.config.ObjectMetadata
import io.lenses.streamreactor.connect.cloud.common.model.UploadableFile
import io.lenses.streamreactor.connect.cloud.common.model.UploadableString
import io.lenses.streamreactor.connect.cloud.common.sink.config.CommitRetryConfig
import io.lenses.streamreactor.connect.cloud.common.sink.metrics.CloudSinkMetrics
import io.lenses.streamreactor.connect.cloud.common.sink.seek.NoOverwriteExistingObject
import io.lenses.streamreactor.connect.cloud.common.sink.seek.ObjectWithETag
import io.lenses.streamreactor.connect.cloud.common.storage._
import io.lenses.streamreactor.connect.cloud.common.storage.StorageInterfaceListFilteringBehaviour
import io.lenses.streamreactor.connect.gcp.storage.storage.GCPStorageFileMetadata
import io.lenses.streamreactor.connect.gcp.storage.storage.GCPStorageStorageInterface
import io.lenses.streamreactor.connect.gcp.storage.storage.GCPTransientErrorClassifier
import SamplePages.emptyPage
import SamplePages.pages
import cats.implicits.none
import com.google.cloud.storage.CopyWriter
import com.google.cloud.storage.Storage.CopyRequest
import ch.qos.logback.classic.{ Level => LogbackLevel }
import ch.qos.logback.classic.{ Logger => LogbackLogger }
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.read.ListAppender
import org.mockito.Answers
import org.mockito.ArgumentCaptor
import org.mockito.ArgumentMatchersSugar
import org.mockito.MockitoSugar
import org.scalatest.BeforeAndAfter
import org.scalatest.EitherValues
import org.scalatest.OptionValues
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import java.io.ByteArrayInputStream
import java.io.File
import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.channels.Channels
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.time.Instant
import java.time.OffsetDateTime
import scala.jdk.CollectionConverters.ListHasAsScala
import scala.jdk.CollectionConverters.SeqHasAsJava

class GCPStorageStorageInterfaceTest
    extends AnyFlatSpec
    with Matchers
    with EitherValues
    with OptionValues
    with MockitoSugar
    with ArgumentMatchersSugar
    with BeforeAndAfter
    with StorageInterfaceListFilteringBehaviour {

  private val client: Storage = mock[Storage](Answers.RETURNS_DEEP_STUBS)

  before {
    reset(client)
  }

  private val connectorTaskId: ConnectorTaskId = ConnectorTaskId("connector", 1, 1)

  private val storageInterface =
    new GCPStorageStorageInterface(connectorTaskId, client, Option.empty)

  private val bucket = "test-bucket"
  //private val prefix = "test-prefix".some
  private val path = "test-path"

  "uploadFile" should "return a NonExistingFileError if the source file does not exist" in {
    val source = new File("/non/existing/file")
    val result = storageInterface.uploadFile(UploadableFile(source), bucket, "test-path")

    result should be(Left(NonExistingFileError(source)))
  }

  "uploadFile" should "return a ZeroByteFileError if the source file has zero bytes" in {
    val source = File.createTempFile("empty-file", "")
    val result = storageInterface.uploadFile(UploadableFile(source), bucket, path)

    result should be(Left(ZeroByteFileError(source)))
  }

  "uploadFile" should "return a Right(Unit) if the upload is successful" in {
    storageInterface.uploadFile(UploadableFile(createTestFile), bucket, path).value should not be empty

    verify(client).createFrom(
      argMatching[BlobInfo] {
        case blobInfo: BlobInfo if blobInfo.getName.equals(path) && blobInfo.getBucket.equals(bucket) =>
      },
      any[Path],
    )
  }

  "uploadFile" should "return a Left(UploadFailedError) if there is an exception during upload" in {
    val source = createTestFile

    when(
      client.createFrom(
        argMatching[BlobInfo] {
          case blobInfo: BlobInfo if blobInfo.getName.equals(path) && blobInfo.getBucket.equals(bucket) =>
        },
        any[Path],
      ),
    ).thenThrow(
      new IllegalStateException("Now remember, walk without rhythm, and we won't attract the worm."),
    )

    val result = storageInterface.uploadFile(UploadableFile(source), bucket, path)

    result.isLeft should be(true)
    result.left.getOrElse(throw new AssertionError("Expected Left")) should be(a[UploadFailedError])
  }

  "pathExists" should "return Right(true) if the path exists" in {

    val mockBlob = mock[Blob]
    when(mockBlob.exists()).thenReturn(true)
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.pathExists(bucket, path)

    result should be(Right(true))
  }

  "pathExists" should "return Right(false) if the path does not exist" in {
    val path = "non-existing-path"

    val mockBlob = mock[Blob]
    when(mockBlob.exists()).thenReturn(false)
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.pathExists(bucket, path)

    result should be(Right(false))
  }

  private def mockGetBlobInvocation(mockBlob: Blob) =
    when(client.get(argMatching[BlobId] {
      case id: BlobId if id.getName.equals(path) && id.getBucket.equals(bucket) =>
    })).thenReturn(mockBlob)

  "pathExists" should "return a Left(FileLoadError) if there is an exception" in {

    when(client.get(argMatching[BlobId] {
      case id: BlobId if id.getName.equals(path) && id.getBucket.equals(bucket) =>
    })).thenThrow(new IllegalStateException(
      "Now, remember, the first step in avoiding a *trap* - is knowing of its existence.",
    ))

    val result = storageInterface.pathExists(bucket, path)

    result.left.value should be(a[PathError])
  }

  "getBlob" should "return the blob content as a stream when successful" in {

    val expectedContent = "Kwisatz Haderach"

    val readChannel: ReadChannel = mockReadChannel(expectedContent)

    val mockBlob = mock[Blob]
    when(mockBlob.reader()).thenReturn(readChannel)
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.getBlob(bucket, path)

    val is: InputStream = result.value
    val asString = new String(org.apache.commons.io.IOUtils.readFully(is, 16))
    asString should be(expectedContent)
  }

  private def mockReadChannel(expectedContent: String): ReadChannel = {
    val channel = Channels.newChannel(new ByteArrayInputStream(expectedContent.getBytes()))
    new ReadChannel {
      override def close(): Unit = channel.close()

      override def seek(position: Long): Unit = ()

      override def setChunkSize(chunkSize: Int): Unit = ()

      override def capture(): RestorableState[ReadChannel] = ???

      override def read(dst: ByteBuffer): Int = channel.read(dst)

      override def isOpen: Boolean = channel.isOpen
    }
  }

  "getBlobAsString" should "return the blob content as a string when successful" in {

    val expectedContent = "Kwisatz Haderach"

    val mockBlob = mock[Blob]
    when(mockBlob.getContent()).thenReturn(expectedContent.getBytes)
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.getBlobAsString(bucket, path)

    result.value should be(expectedContent)
  }

  "getBlobAsString" should "return a Left(FileLoadError) if there is an exception" in {
    val bucket = "test-bucket"
    val path   = "test-path"

    val mockBlob = mock[Blob]
    when(mockBlob.getContent()).thenThrow(
      new IllegalStateException("We have wormsign the likes of which even God has never seen."),
    )
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.getBlobAsString(bucket, path)

    result.left.value should be(a[GeneralFileLoadError])
  }

  "writeStringToFile" should "upload the data string to the specified path when successful" in {
    val bucket = "test-bucket"
    val path   = "test-path"
    val data   = "Test data"

    when(
      client.create(any[BlobInfo], any[Array[Byte]]),
    ).thenAnswer {
      (_: BlobInfo, _: Array[Byte]) =>
        mock[Blob]
    }

    val result = storageInterface.writeStringToFile(bucket, path, UploadableString(data))

    result.value should be(())

    verify(client).create(
      argMatching[BlobInfo] {
        case bi: BlobInfo if bi.getName == path && bi.getBlobId.getBucket == bucket =>
      },
      argMatching[Array[Byte]] {
        case bArray: Array[Byte] if bArray sameElements data.getBytes =>
      },
    )
  }

  "writeStringToFile" should "return a Left(EmptyContentsStringError) if the data string is empty" in {
    val bucket = "test-bucket"
    val path   = "test-path"
    val data   = ""

    val result = storageInterface.writeStringToFile(bucket, path, UploadableString(data))

    result.left.value should be(EmptyContentsStringError(data))
  }

  "writeStringToFile" should "return a Left(FileCreateError) if there is an exception" in {
    val bucket = "test-bucket"
    val path   = "test-path"
    val data   = "Test data"

    when(
      client.create(any[BlobInfo], any[Array[Byte]]),
    ).thenThrow(new IllegalStateException(
      "Behold, as a wild ass in the desert, go I forth to my work.",
    ))
    val result = storageInterface.writeStringToFile(bucket, path, UploadableString(data))

    result.left.value should be(a[FileCreateError])
  }

  "deleteFiles" should "delete the specified files when successful" in {
    val bucket = "test-bucket"
    val files  = Seq("file1", "file2", "file3")

    val boolist = List(true, true, true).map(Boolean.box).asJava
    when(client.delete(
      BlobId.of(bucket, "file1"),
      BlobId.of(bucket, "file2"),
      BlobId.of(bucket, "file3"),
    )).thenReturn(boolist)

    val result = storageInterface.deleteFiles(bucket, files)

    result.value should be(())

    verify(client).delete(
      BlobId.of(bucket, "file1"),
      BlobId.of(bucket, "file2"),
      BlobId.of(bucket, "file3"),
    )
  }

  "listKeysRecursive" should "return a list of keys when successful" in {
    val bucket = "test-bucket"
    val prefix = "test-prefix"

    doReturn(pages.head).when(client).list(bucket, BlobListOption.prefix(prefix))
    val result = storageInterface.listKeysRecursive(bucket, prefix.some)

    val metadata: ListOfKeysResponse[GCPStorageFileMetadata] = result.value.value
    metadata.files.size should be(100)

  }
  "listKeysRecursive" should "return None when no keys are found" in {
    val bucket = "test-bucket"
    val prefix = "non-existing-prefix"

    doReturn(emptyPage).when(client).list(bucket, BlobListOption.prefix(prefix))

    val result = storageInterface.listKeysRecursive(bucket, prefix.some)

    result.value should be(None)
  }

  "listKeysRecursive" should "return a Left(FileListError) if there is an exception" in {
    val bucket = "test-bucket"
    val prefix = Some("test-prefix")

    doThrow(
      new IllegalStateException("I know she has come to test him. No man has ever survived being tested with the box."),
    ).when(client).list(bucket, BlobListOption.prefix(prefix.orNull))

    val result = storageInterface.listKeysRecursive(bucket, prefix)

    result.left.value should be(a[FileListError])
  }

  "getMetadata" should "return the blob metadata when successful" in {

    val expectedSize         = 100L
    val expectedLastModified = OffsetDateTime.now()

    val mockBlob = mock[Blob]
    when(mockBlob.getCreateTimeOffsetDateTime).thenReturn(expectedLastModified)
    when(mockBlob.getSize).thenReturn(expectedSize)
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.getMetadata(bucket, path)
    result.value should be(ObjectMetadata(expectedSize, expectedLastModified.toInstant))
  }

  "getMetadata" should "return a Left(FileLoadError) if there is an exception" in {
    val bucket = "test-bucket"
    val path   = "test-path"

    val mockBlob = mock[Blob]
    when(mockBlob.getContent()).thenThrow(
      new IllegalStateException("We have wormsign the likes of which even God has never seen."),
    )
    mockGetBlobInvocation(mockBlob)

    val result = storageInterface.getMetadata(bucket, path)
    result.left.value should be(a[GeneralFileLoadError])
  }

  "listFileMetaRecursive" should "return a list of metadata when successful" in {
    val bucket = "test-bucket"
    val prefix = "test-prefix"

    doReturn(pages.head).when(client).list(bucket, BlobListOption.prefix(prefix))
    val result = storageInterface.listFileMetaRecursive(bucket, prefix.some)

    val metadata: ListOfMetadataResponse[GCPStorageFileMetadata] = result.value.value
    metadata.files.size should be(100)
    metadata.latestFileMetadata should be(metadata.files.last)
  }

  "listFileMetaRecursive" should "return None when no keys are found" in {
    val bucket = "test-bucket"
    val prefix = "non-existing-prefix"

    doReturn(emptyPage).when(client).list(bucket, BlobListOption.prefix(prefix))

    val result = storageInterface.listFileMetaRecursive(bucket, prefix.some)

    result.value should be(None)
  }

  "listFileMetaRecursive" should "return a Left(FileListError) if there is an exception" in {
    val bucket = "test-bucket"
    val prefix = Some("test-prefix")

    doThrow(
      new IllegalStateException("The spice must flow."),
    ).when(client).list(bucket, BlobListOption.prefix(prefix.orNull))

    val result = storageInterface.listFileMetaRecursive(bucket, prefix)

    result.left.value should be(a[FileListError])
  }

  "list" should "return a list of keys following last file" in {
    val bucket       = "test-bucket"
    val prefix       = "test-prefix"
    val numResults   = 10
    val lastFileMeta = GCPStorageFileMetadata("myFilename", Instant.now())

    doReturn(pages.head).when(client).list(
      bucket,
      BlobListOption.pageSize(numResults.toLong),
      BlobListOption.startOffset("myFilename"),
      BlobListOption.prefix(prefix),
    )
    val result = storageInterface.list(bucket, prefix.some, lastFileMeta.some, numResults)

    verify(client).list(bucket,
                        BlobListOption.pageSize(10.toLong),
                        BlobListOption.startOffset("myFilename"),
                        BlobListOption.prefix(prefix),
    )

    val metadata: ListOfKeysResponse[GCPStorageFileMetadata] = result.value.value
    metadata.files.size should be(10)
    metadata.latestFileMetadata.file should be(metadata.files.last)
  }

  "list" should "return None when no more keys are found" in {
    val bucket       = "test-bucket"
    val prefix       = "non-existing-prefix"
    val numResults   = 10
    val lastFileMeta = GCPStorageFileMetadata("myFilename", Instant.now())

    doReturn(emptyPage).when(client).list(
      bucket,
      BlobListOption.pageSize(numResults.toLong),
      BlobListOption.startOffset("myFilename"),
      BlobListOption.prefix(prefix),
    )
    val result = storageInterface.list(bucket, prefix.some, lastFileMeta.some, numResults)

    verify(client).list(bucket,
                        BlobListOption.pageSize(10.toLong),
                        BlobListOption.startOffset("myFilename"),
                        BlobListOption.prefix(prefix),
    )
    result.value should be(None)
  }

  "list" should "return a Left(FileListError) if there is an exception" in {
    val bucket       = "test-bucket"
    val prefix       = "test-prefix"
    val numResults   = 10
    val lastFileMeta = GCPStorageFileMetadata("myFilename", Instant.now())

    doThrow(
      new IllegalStateException("The spice must flow."),
    ).when(client).list(
      bucket,
      BlobListOption.pageSize(numResults.toLong),
      BlobListOption.startOffset("myFilename"),
      BlobListOption.prefix(prefix),
    )

    val result = storageInterface.list(bucket, prefix.some, lastFileMeta.some, numResults)

    verify(client).list(bucket,
                        BlobListOption.pageSize(10.toLong),
                        BlobListOption.startOffset("myFilename"),
                        BlobListOption.prefix(prefix),
    )
    result.left.value should be(a[FileListError])
  }

  "close" should "close" in {
    storageInterface.close()

    verify(client).close()
  }

  "mvFile" should "move a file from one bucket to another successfully" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobInfo.newBuilder(BlobId.of(newBucket, newPath)).build()

    mockBlobExistence(sourceBlobId)

    when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)
    val result: Either[FileMoveError, Unit] = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)
    result.value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val capturedCopyRequest = copyRequestCaptor.getValue
    capturedCopyRequest.getSource should be(sourceBlobId)
    capturedCopyRequest.getTarget should be(destinationBlobId)
    verifyNoReads()

    verify(client).delete(sourceBlobId)
  }

  private def mockBlobExistence(sourceBlobId: BlobId) = {
    val blob = mock[Blob]
    when(blob.exists()).thenReturn(true)
    when(client.get(sourceBlobId)).thenReturn(blob)
    ()
  }
  private def mockBlobNonExistence1(sourceBlobId: BlobId) = {
    val blob = mock[Blob]
    when(blob.exists()).thenReturn(false)
    when(client.get(sourceBlobId)).thenReturn(blob)
    ()
  }
  private def mockBlobNonExistence2(sourceBlobId: BlobId) = {
    val blob = null
    when(client.get(sourceBlobId)).thenReturn(blob)
    ()
  }

  "mvFile" should "return a FileMoveError if copy fails" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobInfo.newBuilder(BlobId.of(newBucket, newPath)).build()

    mockBlobExistence(sourceBlobId)

    when(client.copy(any[Storage.CopyRequest])).thenThrow(new RuntimeException("Copy failed"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    result.isLeft should be(true)
    result.left.value should be(a[FileMoveError])

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val capturedCopyRequest = copyRequestCaptor.getValue
    capturedCopyRequest.getSource should be(sourceBlobId)
    capturedCopyRequest.getTarget should be(destinationBlobId)

    verify(client, never).delete(sourceBlobId)
  }
  "mvFile" should "return a FileMoveError if delete fails" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobInfo.newBuilder(BlobId.of(newBucket, newPath)).build()

    mockBlobExistence(sourceBlobId)

    when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenThrow(new RuntimeException("Delete failed"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    result.isLeft should be(true)
    result.left.value should be(a[FileMoveError])

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val capturedCopyRequest = copyRequestCaptor.getValue
    capturedCopyRequest.getSource should be(sourceBlobId)
    capturedCopyRequest.getTarget should be(destinationBlobId)

    verify(client).delete(sourceBlobId)
  }

  "mvFile" should "delete the source only after the rewrite completes" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    mockBlobExistence(sourceBlobId)

    val copyWriter = mock[CopyWriter]
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)
    when(client.delete(sourceBlobId)).thenReturn(true)

    storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", none).value should be(())

    val order = org.mockito.Mockito.inOrder(client, copyWriter)
    order.verify(client).copy(any[Storage.CopyRequest])
    order.verify(copyWriter).getResult()
    order.verify(client).delete(sourceBlobId)
  }

  "mvFile" should "keep the source when the rewrite fails with a transient error" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    mockBlobExistence(sourceBlobId)

    val copyWriter = mock[CopyWriter]
    when(copyWriter.getResult()).thenThrow(new StorageException(503, "Service Unavailable"))
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)

    val result = storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", none)

    result.left.value should be(a[FileMoveError])
    verify(copyWriter).getResult()
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "keep the source and not retry when the fallback copy fails its precondition" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    mockBlobExistence(sourceBlobId)

    // The fast copy and the fallback copy both get 412: the second is a real conflict on the
    // destination, returned as master returns it.
    val preconditionFailed = new StorageException(412, "Precondition Failed")
    val copyWriter         = mock[CopyWriter]
    when(copyWriter.getResult()).thenThrow(preconditionFailed)
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)

    // The sink's commit chain calls mvFile through the retry wrapper; a 412 must not be retried.
    val retrying = new RetryingStorageInterface(
      storageInterface,
      CommitRetryConfig(maxAttempts = 3, baseDelayMs = 0L, multiplier = 1.0, maxDelayMs = 0L),
      GCPTransientErrorClassifier,
      new CloudSinkMetrics(),
    )

    val result = retrying.mvFile("oldBucket", "oldPath", "newBucket", "newPath", none)

    result.left.value.exception should be(preconditionFailed)
    verify(client, times(2)).copy(any[Storage.CopyRequest])
    verify(copyWriter, times(2)).getResult()
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "copy with doesNotExist and no read when the target file does not exist" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId = BlobId.of(oldBucket, oldPath)

    when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)
    result.value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val capturedCopyRequest = copyRequestCaptor.getValue
    capturedCopyRequest.getTargetOptions should contain(Storage.BlobTargetOption.doesNotExist())
    verifyNoReads()

    verify(client).delete(sourceBlobId)
  }

  "mvFile" should "fall back to a generationMatch copy if the target file exists" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId = BlobId.of(oldBucket, oldPath)

    mockBlobExistence(sourceBlobId)

    val destinationBlob = mock[Blob]
    when(destinationBlob.getGeneration).thenReturn(123L)

    when(client.get(newBucket, newPath)).thenReturn(destinationBlob) // Target exists
    org.mockito.Mockito.when(client.copy(any[Storage.CopyRequest]))
      .thenThrow(new StorageException(412, "Precondition Failed"))
      .thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, "42".some)
    result.value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client, times(2)).copy(copyRequestCaptor.capture())
    val List(fast, fallback) = copyRequestCaptor.getAllValues.asScala.toList
    fast.getTargetOptions should contain(Storage.BlobTargetOption.doesNotExist())
    fallback.getTargetOptions should contain(Storage.BlobTargetOption.generationMatch(123L))
    fallback.getSourceOptions shouldBe empty

    verify(client).delete(sourceBlobId)
  }
  "mvFile" should "return FileMoveError if the source file does not exist after check" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobInfo.newBuilder(BlobId.of(newBucket, newPath)).build()

    mockBlobExistence(sourceBlobId)

    // Simulate a failure during the copy operation (e.g., source file does not exist)
    when(client.copy(any[Storage.CopyRequest])).thenThrow(new RuntimeException("Source file does not exist"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    // Verify that the result is a FileMoveError
    result.left.value should be(a[FileMoveError])
    result.left.value.message() should include("Source file does not exist")

    // Verify that the copy was attempted
    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val capturedCopyRequest = copyRequestCaptor.getValue
    capturedCopyRequest.getSource should be(sourceBlobId)
    capturedCopyRequest.getTarget should be(destinationBlobId)

    // Verify that delete was not called, as the copy failed
    verify(client, never).delete(sourceBlobId)
  }
  "mvFile" should "return FileMoveError when source missing and destination missing (1)" in {
    // S1: previously this returned Right(()), silently advancing the pending pipeline
    // without ever writing the destination -- silent data loss. New contract:
    // require destination to exist for an idempotent success; otherwise Left.
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobId.of(newBucket, newPath)

    mockBlobNonExistence1(sourceBlobId)
    mockBlobNonExistence1(destinationBlobId)
    when(client.copy(any[CopyRequest])).thenThrow(new StorageException(404, "Not Found"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    result.left.value shouldBe a[FileMoveError]
    result.left.value.message() should include("both missing")
    verify(client, times(1)).copy(any[CopyRequest])
    verify(client).get(sourceBlobId)
    verify(client).get(destinationBlobId)
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "return FileMoveError when source missing and destination missing (2)" in {
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobId.of(newBucket, newPath)

    mockBlobNonExistence2(sourceBlobId)
    mockBlobNonExistence2(destinationBlobId)
    when(client.copy(any[CopyRequest])).thenThrow(new StorageException(404, "Not Found"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    result.left.value shouldBe a[FileMoveError]
    result.left.value.message() should include("both missing")
    verify(client, times(1)).copy(any[CopyRequest])
    verify(client).get(sourceBlobId)
    verify(client).get(destinationBlobId)
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "return Right when source missing but destination already exists (idempotent replay)" in {
    // S1: a previous mvFile completed (source deleted, destination written). On
    // pending-state replay we may be asked to do the move again; the contract is
    // idempotent success.
    val oldBucket = "oldBucket"
    val oldPath   = "oldPath"
    val newBucket = "newBucket"
    val newPath   = "newPath"

    val sourceBlobId      = BlobId.of(oldBucket, oldPath)
    val destinationBlobId = BlobId.of(newBucket, newPath)

    mockBlobNonExistence1(sourceBlobId)
    mockBlobExistence(destinationBlobId)
    when(client.copy(any[CopyRequest])).thenThrow(new StorageException(404, "Not Found"))

    val result = storageInterface.mvFile(oldBucket, oldPath, newBucket, newPath, none)

    result.value should be(())
    verify(client, times(1)).copy(any[CopyRequest])
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "send one copy and one delete and no read when the destination is absent" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    val copyWriter   = mock[CopyWriter]
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)
    when(client.delete(sourceBlobId)).thenReturn(true)

    storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    val order = org.mockito.Mockito.inOrder(client, copyWriter)
    order.verify(client).copy(copyRequestCaptor.capture())
    order.verify(copyWriter).getResult()
    order.verify(client).delete(sourceBlobId)
    val request = copyRequestCaptor.getValue
    request.getSource should be(sourceBlobId)
    request.getSourceOptions.asScala.toList shouldBe List(Storage.BlobSourceOption.generationMatch(42L))
    request.getTargetOptions.asScala.toList shouldBe List(Storage.BlobTargetOption.doesNotExist())
    verify(client, times(1)).copy(any[Storage.CopyRequest])
    verifyNoReads()
  }

  Seq("no generation" -> none[String], "an eTag that is not a number" -> "placeholder".some).foreach {
    case (label, maybeEtag) =>
      "mvFile" should s"copy with only the target precondition when given $label" in {
        val sourceBlobId = BlobId.of("oldBucket", "oldPath")
        when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
        when(client.delete(sourceBlobId)).thenReturn(true)

        storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", maybeEtag).value should be(())

        val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] =
          ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
        verify(client).copy(copyRequestCaptor.capture())
        copyRequestCaptor.getValue.getSourceOptions shouldBe empty
        copyRequestCaptor.getValue.getTargetOptions.asScala.toList shouldBe List(
          Storage.BlobTargetOption.doesNotExist(),
        )
        verifyNoReads()
      }
  }

  for {
    code    <- Seq(404, 412)
    throwAt <- Seq("copy", "getResult")
  } "mvFile" should s"fall back to the lookups once when $throwAt reports $code" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    mockBlobExistence(sourceBlobId)
    when(client.get("newBucket", "newPath")).thenReturn(null) // Target does not exist
    val failure        = new StorageException(code, "fast path refused")
    val fallbackWriter = mock[CopyWriter]
    if (throwAt == "copy") {
      org.mockito.Mockito.when(client.copy(any[Storage.CopyRequest])).thenThrow(failure).thenReturn(fallbackWriter)
    } else {
      val fastWriter = mock[CopyWriter]
      when(fastWriter.getResult()).thenThrow(failure)
      when(client.copy(any[Storage.CopyRequest])).thenReturn(fastWriter, fallbackWriter)
    }
    when(client.delete(sourceBlobId)).thenReturn(true)

    storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())

    // One fast copy, then master's lookups and one copy; the fallback never re-enters the fast path.
    verify(client, times(2)).copy(any[Storage.CopyRequest])
    verify(client).get(sourceBlobId)
    verify(client).get("newBucket", "newPath")
    verify(fallbackWriter).getResult()
    verify(client).delete(sourceBlobId)
  }

  Seq(404, 412).foreach { code =>
    "mvFile" should s"return Left and not fall back when the delete reports $code" in {
      val sourceBlobId = BlobId.of("oldBucket", "oldPath")
      val failure      = new StorageException(code, "delete refused")
      when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
      when(client.delete(sourceBlobId)).thenThrow(failure)

      val result = storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some)

      result.left.value.exception should be(failure)
      verify(client, times(1)).copy(any[Storage.CopyRequest])
      verifyNoReads()
    }
  }

  "mvFile" should "delete the source with no precondition" in {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    when(client.copy(any[Storage.CopyRequest])).thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)

    storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())

    verify(client).delete(sourceBlobId)
    verify(client, never).delete(eqTo(sourceBlobId), any[Storage.BlobSourceOption])
  }

  private val GenerationWarning = "mvFile: source generation differs from the recorded one"

  /** Runs `f` and returns the WARN messages the storage interface logged meanwhile. */
  private def warningsDuring(f: => Any): Seq[String] = {
    val gcsLogger = LoggerFactory.getLogger(classOf[GCPStorageStorageInterface]).asInstanceOf[LogbackLogger]
    val appender  = new ListAppender[ILoggingEvent]()
    appender.start()
    gcsLogger.addAppender(appender)
    try { val _ = f }
    finally { val _ = gcsLogger.detachAppender(appender) }
    appender.list.asScala.toSeq.filter(_.getLevel == LogbackLevel.WARN).map(_.getFormattedMessage)
  }

  /** A refused fast copy, then the lookups find the source at `sourceGeneration` and no destination. */
  private def stubFallbackWithSourceAt(sourceGeneration: Long): BlobId = {
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    val sourceBlob   = mock[Blob]
    when(sourceBlob.exists()).thenReturn(true)
    when(sourceBlob.getGeneration).thenReturn(java.lang.Long.valueOf(sourceGeneration))
    when(client.get(sourceBlobId)).thenReturn(sourceBlob)
    when(client.get("newBucket", "newPath")).thenReturn(null)
    org.mockito.Mockito.when(client.copy(any[Storage.CopyRequest]))
      .thenThrow(new StorageException(412, "Precondition Failed"))
      .thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)
    sourceBlobId
  }

  "mvFile" should "log one WARN and still move when the fallback finds the source at another generation" in {
    val sourceBlobId = stubFallbackWithSourceAt(7L)

    val warnings = warningsDuring {
      storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())
    }

    val mismatch = warnings.filter(_.startsWith(GenerationWarning))
    mismatch should have size 1
    mismatch.head should (include("oldBucket/oldPath") and include("recorded=42") and include("found=7") and
      include("newBucket/newPath"))
    verify(client, times(2)).copy(any[Storage.CopyRequest])
    verify(client).delete(sourceBlobId)
  }

  "mvFile" should "log no generation WARN when the fallback finds the source at the recorded generation" in {
    stubFallbackWithSourceAt(42L)

    val warnings = warningsDuring {
      storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())
    }

    warnings.filter(_.startsWith(GenerationWarning)) shouldBe empty
  }

  "mvFile" should "log no generation WARN when no generation was recorded" in {
    stubFallbackWithSourceAt(7L)

    val warnings = warningsDuring {
      storageInterface.mvFile("oldBucket", "oldPath", "newBucket", "newPath", none).value should be(())
    }

    warnings.filter(_.startsWith(GenerationWarning)) shouldBe empty
  }

  private def retrying = new RetryingStorageInterface(
    storageInterface,
    CommitRetryConfig(maxAttempts = 3, baseDelayMs = 0L, multiplier = 1.0, maxDelayMs = 0L),
    GCPTransientErrorClassifier,
    new CloudSinkMetrics(),
  )

  "mvFile" should "settle a retried move through the lookups when the lost copy had landed" in {
    // Attempt 1's rewrite fails with 503 after GCS committed it. The retry's fast copy then finds
    // the destination present (412) and the lookups overwrite it with the same source.
    val sourceBlobId = BlobId.of("oldBucket", "oldPath")
    mockBlobExistence(sourceBlobId)
    val destinationBlob = mock[Blob]
    when(destinationBlob.getGeneration).thenReturn(5L)
    when(client.get("newBucket", "newPath")).thenReturn(destinationBlob)
    val lostResponse = mock[CopyWriter]
    when(lostResponse.getResult()).thenThrow(new StorageException(503, "Service Unavailable"))
    org.mockito.Mockito.when(client.copy(any[Storage.CopyRequest]))
      .thenReturn(lostResponse)
      .thenThrow(new StorageException(412, "Precondition Failed"))
      .thenReturn(mock[CopyWriter])
    when(client.delete(sourceBlobId)).thenReturn(true)

    retrying.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client, times(3)).copy(copyRequestCaptor.capture())
    copyRequestCaptor.getAllValues.asScala.last.getTargetOptions should contain(
      Storage.BlobTargetOption.generationMatch(5L),
    )
    verify(client, times(1)).delete(sourceBlobId)
  }

  "mvFile" should "return Right when a stale copy races a recovery that already moved the object" in {
    // A replaced task re-runs a Copy the new owner already completed. Before the fast path, its
    // copy error failed the task at the copy; now the lookups settle it and the task is fenced at
    // its next lock write instead. The 404 never reaches the retry wrapper.
    val sourceBlobId      = BlobId.of("oldBucket", "oldPath")
    val destinationBlobId = BlobId.of("newBucket", "newPath")
    mockBlobNonExistence2(sourceBlobId)
    mockBlobExistence(destinationBlobId)
    when(client.copy(any[Storage.CopyRequest])).thenThrow(new StorageException(404, "Not Found"))

    retrying.mvFile("oldBucket", "oldPath", "newBucket", "newPath", "42".some).value should be(())

    verify(client, times(1)).copy(any[Storage.CopyRequest])
    verify(client, never).delete(sourceBlobId)
  }

  "mvFile" should "return FileMoveError, not throw, when the request cannot be built" in {
    val result = storageInterface.mvFile("oldBucket", "oldPath", "newBucket", null, "42".some)

    result.left.value shouldBe a[FileMoveError]
    verify(client, never).copy(any[Storage.CopyRequest])
    verify(client, never).delete(any[BlobId])
  }

  "mvFile" should "stop the chain when the source disappears between the lookup and the fallback copy" in {
    // A replaced task's fast copy is refused because the new owner's copy of the same object has
    // just landed (412). Its lookup still finds the source; the owner then deletes it, so the
    // fallback copy gets 404. The move fails once, without looping; the chain stops at that Copy,
    // runs no later Copy and writes no lock, so the stale task changes nothing more.
    implicit val taskId: ConnectorTaskId = connectorTaskId
    val sourceBlobId = BlobId.of(bucket, "temp-1")
    mockBlobExistence(sourceBlobId)
    val destinationBlob = mock[Blob]
    when(destinationBlob.getGeneration).thenReturn(9L)
    when(client.get(bucket, "final-1")).thenReturn(destinationBlob)
    val sourceGone = new StorageException(404, "Not Found")
    org.mockito.Mockito.when(client.copy(any[Storage.CopyRequest]))
      .thenThrow(new StorageException(412, "Precondition Failed"))
      .thenThrow(sourceGone)
    var lockWrites = 0
    val fnIndexUpdate: (TopicPartition, Option[Offset], Option[PendingState]) => Either[SinkError, Option[Offset]] =
      (_, offset, _) => { lockWrites += 1; Right(offset) }

    val result = new PendingOperationsProcessors(retrying).processPendingOperations(
      Topic("topic").withPartition(0),
      Some(Offset(9)),
      PendingState(
        Offset(20),
        NonEmptyList.of[FileOperation](
          CopyOperation(bucket, "temp-1", "final-1", "42"),
          CopyOperation(bucket, "temp-2", "final-2", "43"),
        ),
      ),
      fnIndexUpdate,
    )

    result.left.value shouldBe a[FatalCloudSinkError]
    result.left.value.exception() shouldBe Some(sourceGone)
    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client, times(2)).copy(copyRequestCaptor.capture())
    copyRequestCaptor.getAllValues.asScala.map(_.getSource.getName).toList shouldBe List("temp-1", "temp-1")
    verify(client, never).delete(any[BlobId])
    lockWrites shouldBe 0
  }

  private def verifyNoReads(): Unit = {
    verify(client, never).get(any[BlobId])
    verify(client, never).get(any[String], any[String])
    ()
  }

  private def createTestFile = {
    val source = File.createTempFile("a-file", "")
    Files.writeString(source.toPath, "real file content", StandardOpenOption.WRITE)
    source
  }

  // ── writeBlobToFile — lost no-overwrite create race ──────────────────────

  private case class TestIndexFile(owner: String, offset: Option[Long])
  private implicit val testIndexFileEncoder: io.circe.Encoder[TestIndexFile] =
    io.circe.generic.semiauto.deriveEncoder[TestIndexFile]

  "writeBlobToFile" should "return NonOverwriteFileExistsError when NoOverwriteExistingObject loses the race (412)" in {
    when(client.create(any[BlobInfo], any[Array[Byte]], any[BlobTargetOption]))
      .thenThrow(new StorageException(412, "Precondition Failed"))

    val result =
      storageInterface.writeBlobToFile("bucket", "path", NoOverwriteExistingObject(TestIndexFile("o", Some(1L))))

    result.isLeft should be(true)
    result.left.value shouldBe a[NonOverwriteFileExistsError]
  }

  it should "return FileCreateError (not NonOverwriteFileExistsError) when ObjectWithETag and 412 — fencing must stay fatal" in {
    when(client.create(any[BlobInfo], any[Array[Byte]], any[BlobTargetOption]))
      .thenThrow(new StorageException(412, "Precondition Failed"))

    val result =
      storageInterface.writeBlobToFile("bucket", "path", ObjectWithETag(TestIndexFile("o", Some(1L)), "123"))

    result.isLeft should be(true)
    result.left.value shouldBe a[FileCreateError]
  }

  it should "return FileCreateError when NoOverwriteExistingObject fails with a non-412 error" in {
    when(client.create(any[BlobInfo], any[Array[Byte]], any[BlobTargetOption]))
      .thenThrow(new StorageException(500, "Internal Error"))

    val result =
      storageInterface.writeBlobToFile("bucket", "path", NoOverwriteExistingObject(TestIndexFile("o", Some(1L))))

    result.isLeft should be(true)
    result.left.value shouldBe a[FileCreateError]
  }

  // ── LC-318: shared list-filtering contract (StorageInterfaceListFilteringBehaviour) ──────

  private def mockFixtureBlob(obj: FilterFixtureObject): Blob = {
    val blob = mock[Blob]
    when(blob.getName).thenReturn(obj.key)
    when(blob.getSize).thenReturn(java.lang.Long.valueOf(obj.sizeBytes))
    when(blob.getCreateTimeOffsetDateTime).thenReturn(OffsetDateTime.now())
    blob
  }

  private def mockFixturePage(objects: Seq[FilterFixtureObject], nextPage: Page[Blob] = null): Page[Blob] = {
    // Blobs must be fully stubbed BEFORE starting the `page.getValues` stub below: nesting a
    // `when(...).thenReturn(...)` call inside the argument expression of another unfinished
    // `when(...).thenReturn(...)` confuses Mockito's (thread-local) stubbing progress tracker
    // and raises UnfinishedStubbingException.
    val blobs = objects.map(mockFixtureBlob)
    val page  = mock[Page[Blob]]
    when(page.getValues).thenReturn(blobs.asJava)
    when(page.getNextPage).thenReturn(nextPage)
    page
  }

  override def listWithFixture(
    objects: Seq[FilterFixtureObject],
  ): Either[FileListError, Option[ListOfKeysResponse[_]]] = {
    val page = mockFixturePage(objects)
    doReturn(page).when(client).list(bucket, BlobListOption.pageSize(objects.size.toLong))
    storageInterface.list(bucket, none, none, objects.size)
  }

  override def listKeysRecursiveWithFixture(
    objects: Seq[FilterFixtureObject],
  ): Either[FileListError, Option[ListOfKeysResponse[_]]] = {
    val page = mockFixturePage(objects)
    doReturn(page).when(client).list(bucket)
    storageInterface.listKeysRecursive(bucket, none)
  }

  override def listFileMetaRecursiveWithFixture(
    objects: Seq[FilterFixtureObject],
  ): Either[FileListError, Option[ListOfMetadataResponse[_ <: FileMetadata]]] = {
    val page = mockFixturePage(objects)
    doReturn(page).when(client).list(bucket)
    storageInterface.listFileMetaRecursive(bucket, none)
  }

  // ── LC-318: GCS-specific regression tests (not part of the shared contract) ──────────────

  "list" should "still advance the pagination marker when a page consists entirely of markers/zero-byte objects" in {
    // GCS deliberately keeps the RAW last blob as its pagination marker (as S3 does since
    // LC-344). This proves a
    // page of nothing but directory markers/zero-byte objects does not stall pagination:
    // the next poll can still resume via startOffset(marker).
    // Marker size is non-zero so it is filtered only by the "/"-suffix rule (same witness
    // discipline as the shared mixedFixture).
    val allFiltered = Seq(FilterFixtureObject(zeroByteKey, 0L), FilterFixtureObject(markerKey, 42L))
    val page        = mockFixturePage(allFiltered)
    doReturn(page).when(client).list(bucket, BlobListOption.pageSize(allFiltered.size.toLong))

    val result = storageInterface.list(bucket, none, none, allFiltered.size)

    val response = result.value.value
    response.files shouldBe empty
    response.latestFileMetadata.file should be(markerKey)
  }

  "listKeysRecursive" should "exclude zero-byte objects and directory markers across multiple pages" in {
    val secondPage = mockFixturePage(Seq(FilterFixtureObject(validKey, 42L)))
    val firstPage = mockFixturePage(
      Seq(FilterFixtureObject(zeroByteKey, 0L), FilterFixtureObject(markerKey, 42L)),
      nextPage = secondPage,
    )
    doReturn(firstPage).when(client).list(bucket)

    val result = storageInterface.listKeysRecursive(bucket, none)

    result.value.value.files should contain only validKey
  }

  "list" should "keep an object whose size is not reported (fail open) rather than dropping it" in {
    // Blob.getSize is a nullable java.lang.Long. Mockito returns 0L for an *unstubbed* boxed
    // Long, so null (the real "size omitted" case) must be stubbed explicitly. Dropping
    // unknown-size objects would silently starve the source, so isDataObject fails open.
    // Reverting `forall` to `exists` must fail here.
    val blob = mock[Blob]
    when(blob.getName).thenReturn(validKey)
    when(blob.getSize).thenReturn(null.asInstanceOf[java.lang.Long])
    when(blob.getCreateTimeOffsetDateTime).thenReturn(OffsetDateTime.now())
    val page = mock[Page[Blob]]
    when(page.getValues).thenReturn(Seq(blob).asJava)
    when(page.getNextPage).thenReturn(null)
    doReturn(page).when(client).list(bucket, BlobListOption.pageSize(1L))

    storageInterface.list(bucket, none, none, 1).value.value.files should contain only validKey
  }

  private def mockTouchableBlob(generation: Long): Unit = {
    val blob = mock[Blob]
    when(blob.getGeneration).thenReturn(generation)
    when(client.get(BlobId.of(bucket, path))).thenReturn(blob)
    ()
  }

  "touchFile" should "rewrite the current generation onto itself and wait for the rewrite to complete" in {
    mockTouchableBlob(42L)
    val copyWriter = mock[CopyWriter]
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)

    storageInterface.touchFile(bucket, path).value should be(())

    val copyRequestCaptor: ArgumentCaptor[Storage.CopyRequest] = ArgumentCaptor.forClass(classOf[Storage.CopyRequest])
    verify(client).copy(copyRequestCaptor.capture())
    val request = copyRequestCaptor.getValue
    request.getSource should be(BlobId.of(bucket, path, 42L))
    request.getTarget.getBlobId should be(BlobId.of(bucket, path))
    request.getTargetOptions should contain(Storage.BlobTargetOption.generationMatch(42L))
    verify(copyWriter).getResult()
  }

  "touchFile" should "fail when a newer generation lands while the rewrite runs" in {
    mockTouchableBlob(42L)
    val preconditionFailed = new StorageException(412, "Precondition Failed")
    val copyWriter         = mock[CopyWriter]
    when(copyWriter.getResult()).thenThrow(preconditionFailed)
    when(client.copy(any[Storage.CopyRequest])).thenReturn(copyWriter)

    val result = storageInterface.touchFile(bucket, path)

    result.left.value should be(a[FileTouchError])
    result.left.value.exception should be(preconditionFailed)
  }

  "touchFile" should "fail without copying when the file no longer exists" in {
    when(client.get(BlobId.of(bucket, path))).thenReturn(null)

    storageInterface.touchFile(bucket, path).left.value should be(a[FileTouchError])
    verify(client, never).copy(any[Storage.CopyRequest])
  }

}
