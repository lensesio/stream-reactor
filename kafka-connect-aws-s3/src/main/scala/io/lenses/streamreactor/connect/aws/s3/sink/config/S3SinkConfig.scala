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
package io.lenses.streamreactor.connect.aws.s3.sink.config

import com.typesafe.scalalogging.LazyLogging
import io.lenses.streamreactor.common.config.base.RetryConfig
import io.lenses.streamreactor.common.errors.ErrorPolicy
import io.lenses.streamreactor.connect.aws.s3.config.DeleteModeOptions
import io.lenses.streamreactor.connect.aws.s3.config.S3ConfigSettings.LOG_METRICS_CONFIG
import io.lenses.streamreactor.connect.aws.s3.config.S3ConnectionConfig
import io.lenses.streamreactor.connect.aws.s3.storage.AwsS3StorageInterface
import io.lenses.streamreactor.connect.cloud.common.config.ConnectorTaskId
import io.lenses.streamreactor.connect.cloud.common.config.traits.CloudSinkConfig
import io.lenses.streamreactor.connect.cloud.common.config.traits.PropsToConfigConverter
import io.lenses.streamreactor.connect.cloud.common.formats.writer.schema.SchemaChangeDetector
import io.lenses.streamreactor.connect.cloud.common.model.CompressionCodec
import io.lenses.streamreactor.connect.cloud.common.model.location.CloudLocationValidator
import io.lenses.streamreactor.connect.cloud.common.sink.config.CloudSinkBucketOptions
import io.lenses.streamreactor.connect.cloud.common.sink.config.CommitRetryConfig
import io.lenses.streamreactor.connect.cloud.common.sink.config.IndexOptions

import scala.util.Try

object S3SinkConfig extends PropsToConfigConverter[S3SinkConfig] with LazyLogging {

  override def fromProps(
    connectorTaskId: ConnectorTaskId,
    props:           Map[String, AnyRef],
  )(
    implicit
    cloudLocationValidator: CloudLocationValidator,
  ): Either[Throwable, S3SinkConfig] =
    for {
      conf         <- Try(S3SinkConfigDefBuilder(props)).toEither
      s3SinkConfig <- S3SinkConfig.apply(connectorTaskId, conf)
    } yield s3SinkConfig

  /**
   * With batch delete, temp-file deletes go out as one `DeleteObjects` per `gc.batch.size` chunk, and S3
   * refuses more than [[AwsS3StorageInterface.DeleteObjectsMaxKeys]] keys in one. A larger value is lowered
   * to that limit, with a warning, so a connector already running with one still starts.
   */
  private[config] def capGcBatchSize(indexOptions: Option[IndexOptions], batchDelete: Boolean): Option[IndexOptions] =
    indexOptions.map { io =>
      val limit = AwsS3StorageInterface.DeleteObjectsMaxKeys
      if (!batchDelete || io.gcBatchSize <= limit) io
      else {
        logger.warn(
          s"${S3SinkConfigDef.GC_BATCH_SIZE}=${io.gcBatchSize} is above the $limit keys S3 accepts in one " +
            s"DeleteObjects request, which ${S3SinkConfigDef.DELETE_MODE}=${DeleteModeOptions.BatchDelete.entryName} " +
            s"uses for temp-file deletes. Using $limit. Set it to $limit or less, or set " +
            s"${S3SinkConfigDef.DELETE_MODE}=${DeleteModeOptions.SeparateDelete.entryName}, to remove this warning.",
        )
        io.copy(gcBatchSize = limit)
      }
    }

  private def apply(
    connectorTaskId:    ConnectorTaskId,
    s3ConfigDefBuilder: S3SinkConfigDefBuilder,
  )(
    implicit
    cloudLocationValidator: CloudLocationValidator,
  ): Either[Throwable, S3SinkConfig] =
    for {
      sinkBucketOptions              <- CloudSinkBucketOptions(connectorTaskId, s3ConfigDefBuilder)
      batchDeleteOn                   = s3ConfigDefBuilder.batchDelete()
      indexOptions                    = capGcBatchSize(s3ConfigDefBuilder.getIndexSettings, batchDeleteOn)
      logMetrics                      = s3ConfigDefBuilder.getBoolean(LOG_METRICS_CONFIG)
      schemaChangeDetector            = s3ConfigDefBuilder.schemaChangeDetector()
      latestSchemaOptimizationEnabled = s3ConfigDefBuilder.getEnableLatestSchemaOptimization()
    } yield S3SinkConfig(
      S3ConnectionConfig(s3ConfigDefBuilder.getParsedValues),
      sinkBucketOptions,
      indexOptions,
      s3ConfigDefBuilder.getCompressionCodec(),
      batchDeleteOn,
      errorPolicy                 = s3ConfigDefBuilder.getErrorPolicyOrDefault,
      connectorRetryConfig        = s3ConfigDefBuilder.getRetryConfig,
      commitRetryConfig           = s3ConfigDefBuilder.getCommitRetryConfig,
      logMetrics                  = logMetrics,
      schemaChangeDetector        = schemaChangeDetector,
      skipNullValues              = s3ConfigDefBuilder.skipNullValues(),
      latestSchemaForWriteEnabled = latestSchemaOptimizationEnabled,
    )

}

case class S3SinkConfig(
  connectionConfig:            S3ConnectionConfig,
  bucketOptions:               Seq[CloudSinkBucketOptions] = Seq.empty,
  indexOptions:                Option[IndexOptions],
  compressionCodec:            CompressionCodec,
  batchDelete:                 Boolean,
  errorPolicy:                 ErrorPolicy,
  connectorRetryConfig:        RetryConfig,
  commitRetryConfig:           CommitRetryConfig           = CommitRetryConfig.Default,
  logMetrics:                  Boolean,
  schemaChangeDetector:        SchemaChangeDetector,
  skipNullValues:              Boolean,
  latestSchemaForWriteEnabled: Boolean,
) extends CloudSinkConfig[S3ConnectionConfig]
