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

import io.lenses.streamreactor.connect.cloud.common.model.UploadableString
import io.lenses.streamreactor.connect.cloud.common.storage.ConditionalDelete
import io.lenses.streamreactor.connect.cloud.common.storage.DeleteOutcome
import io.lenses.streamreactor.connect.gcp.storage.utils.GCPProxyContainerTest
import org.scalatest.EitherValues
import org.scalatest.matchers.should.Matchers

/**
 * One `deleteFilesIfMatch` call larger than a single batch HTTP request (the SDK sends up to 100
 * deletes per request), through the connector's `GCPStorageStorageInterface` against the emulator.
 *
 * There is no stale-generation case here: the emulator does not honour `ifGenerationMatch` on
 * batched deletes, so a stale generation is deleted with a 200 instead of failing with a 412. The
 * real-cloud IT and the unit tests cover the 412 path.
 */
class GCPStorageBatchConditionalDeleteIT extends GCPProxyContainerTest with Matchers with EitherValues {

  "deleteFilesIfMatch" should "return one outcome per entry, in input order, across several batch requests" in {
    val prefix  = "batch-conditional-delete"
    val present = 150
    // Spread across the first request (below 100) and the second (100 and above) of the batch.
    val missingPositions = Set(5, 50, 99, 100, 101, 130, 155, 157, 158, 159)
    val total            = present + missingPositions.size

    val presentPaths = (0 until present).map(i => s"$prefix/present-$i")
    val generations = presentPaths.map { path =>
      storageInterface.writeStringToFile(BucketName, path, UploadableString("v1")).value
      storageInterface.getBlobAsStringAndEtag(BucketName, path).value._2
    }

    val remaining = presentPaths.zip(generations).iterator
    val entries = (0 until total).map { position =>
      if (missingPositions(position)) ConditionalDelete(s"$prefix/missing-$position", "1")
      else {
        val (path, generation) = remaining.next()
        ConditionalDelete(path, generation)
      }
    }
    val expected = (0 until total).map { position =>
      if (missingPositions(position)) DeleteOutcome.NotFound else DeleteOutcome.Deleted
    }

    entries should have size total.toLong
    storageInterface.conditionalDeleteMaxObjects shouldBe 100

    val outcomes = storageInterface.deleteFilesIfMatch(BucketName, entries)

    info(
      s"outcomes: ${outcomes.count(_ == DeleteOutcome.Deleted)} deleted, ${outcomes.count(_ == DeleteOutcome.NotFound)} not found",
    )
    outcomes shouldBe expected
    storageInterface.listKeysRecursive(BucketName, Some(prefix)).value shouldBe None
  }
}
