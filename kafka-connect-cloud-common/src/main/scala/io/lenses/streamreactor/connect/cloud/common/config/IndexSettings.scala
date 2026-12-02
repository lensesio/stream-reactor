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
package io.lenses.streamreactor.connect.cloud.common.config

import com.typesafe.scalalogging.LazyLogging
import io.lenses.streamreactor.common.config.base.traits.BaseSettings
import io.lenses.streamreactor.common.config.base.traits.WithConnectorPrefix
import io.lenses.streamreactor.connect.cloud.common.sink.config.IndexOptions
import io.lenses.streamreactor.connect.cloud.common.sink.seek.CommitMode
import io.lenses.streamreactor.connect.cloud.common.sink.seek.IndexManagerV2
import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.common.config.ConfigDef.Importance
import org.apache.kafka.common.config.ConfigDef.Type
import org.apache.kafka.common.config.ConfigException

trait IndexConfigKeys extends WithConnectorPrefix {

  val SEEK_MAX_INDEX_FILES = s"$connectorPrefix.seek.max.files"
  private val SEEK_MAX_INDEX_FILES_DOC =
    s"Maximum index files to allow per topic/partition.  Advisable to not raise this: if a large number of files build up this means there is a problem with file deletion."
  private val SEEK_MAX_INDEX_FILES_DEFAULT = 5

  val INDEXES_DIRECTORY_NAME = s"$connectorPrefix.indexes.name"
  private val INDEXES_DIRECTORY_NAME_DOC =
    s"Name of the indexes directory"
  private val INDEXES_DIRECTORY_NAME_DEFAULT = ".indexes"

  val ENABLE_EXACTLY_ONCE = s"$connectorPrefix.exactly.once.enable"
  private val ENABLE_EXACTLY_ONCE_DOC =
    s"Exactly once is enabled by default.  It works by keeping an .indexes directory at the root of your bucket with subdirectories for indexes.  Exactly once support can be disabled and the default offset tracking from kafka can be used instead by setting this to false."
  private val ENABLE_EXACTLY_ONCE_DEFAULT = true

  val EXACTLY_ONCE_COMMIT_MODE = s"$connectorPrefix.exactly.once.commit.mode"
  private val EXACTLY_ONCE_COMMIT_MODE_DOC =
    s"How writers for one Kafka topic-partition are committed when exactly once is enabled. " +
      s"Case-insensitive. '${CommitMode.GranularName}' (default) commits each PARTITIONBY writer " +
      s"independently against its own granular lock, which requires the PARTITIONBY keys to be a " +
      s"deterministic function of the record. " +
      s"'${CommitMode.BatchName}' commits all writers on a Kafka partition together through a single lock " +
      s"compare-and-swap and does not require deterministic PARTITIONBY keys; it writes one file per open " +
      s"writer per flush. Switching modes requires the connector to be stopped first."
  private val EXACTLY_ONCE_COMMIT_MODE_DEFAULT = CommitMode.GranularName

  val GC_INTERVAL_SECONDS = s"$connectorPrefix.indexes.gc.interval.seconds"
  private val GC_INTERVAL_SECONDS_DOC =
    s"Interval in seconds between background garbage-collection sweeps that delete obsolete granular lock files from cloud storage. " +
      s"Lower values clean up faster but increase API calls; higher values reduce API cost at the expense of lingering orphaned lock files."
  private val GC_INTERVAL_SECONDS_DEFAULT = IndexManagerV2.DefaultGcIntervalSeconds

  val GC_BATCH_SIZE = s"$connectorPrefix.indexes.gc.batch.size"
  private val GC_BATCH_SIZE_DOC =
    s"Maximum number of paths the background garbage collection passes to one delete call. " +
      s"Lock file deletes are further capped at what the store sends as one request: 1000 on S3 with batch delete " +
      s"(the DeleteObjects limit), 100 on GCS (one HTTP batch request), and 1 on Azure and on S3 with separate deletes. " +
      s"Temp-file deletes (lock temp orphans, batch temp sweeps) use this size; on S3 with batch delete a value " +
      s"above 1000 is lowered to 1000, with a warning at startup."
  private val GC_BATCH_SIZE_DEFAULT = IndexManagerV2.DefaultGcBatchSize

  val GC_SWEEP_ENABLED = s"$connectorPrefix.indexes.gc.sweep.enabled"
  private val GC_SWEEP_ENABLED_DOC =
    s"Enable or disable the periodic orphan sweep that discovers and deletes granular lock files in cloud storage " +
      s"not tracked by the in-memory cache (e.g. from prior runs with different partition keys). " +
      s"Each task sweeps only its own partitions."
  private val GC_SWEEP_ENABLED_DEFAULT = IndexManagerV2.DefaultGcSweepEnabled

  val GC_SWEEP_INTERVAL_SECONDS = s"$connectorPrefix.indexes.gc.sweep.interval.seconds"
  private val GC_SWEEP_INTERVAL_SECONDS_DOC =
    s"How often (in seconds) the orphan sweep job runs. " +
      s"Controls scheduling only -- each cycle scans for orphaned lock files left by prior task instances. " +
      s"Only effective when the sweep is enabled via ${GC_SWEEP_ENABLED}."
  private val GC_SWEEP_INTERVAL_SECONDS_DEFAULT = IndexManagerV2.DefaultGcSweepIntervalSeconds

  val GC_SWEEP_MIN_AGE_SECONDS = s"$connectorPrefix.indexes.gc.sweep.min.age.seconds"
  private val GC_SWEEP_MIN_AGE_SECONDS_DOC =
    s"Minimum age (in seconds) an object must have before a sweep considers it for deletion. In " +
      s"'${CommitMode.GranularName}' mode this gates the periodic granular-lock orphan sweep " +
      s"(files whose lastModified is more recent than this are skipped without a GET read, reducing API " +
      s"cost; should be >= the sweep interval to avoid examining files created since the last sweep). In " +
      s"'${CommitMode.BatchName}' mode this also gates deletion of orphaned `.temp-upload` objects, both " +
      s"at every connector open() and, if the sweep is enabled, on the same periodic schedule."
  private val GC_SWEEP_MIN_AGE_SECONDS_DEFAULT = IndexManagerV2.DefaultGcSweepMinAgeSeconds

  val GC_SWEEP_MAX_READS = s"$connectorPrefix.indexes.gc.sweep.max.reads"
  private val GC_SWEEP_MAX_READS_DOC =
    s"Maximum number of GET requests (lock file reads) per sweep cycle across all partitions. " +
      s"When the cap is exhausted, remaining partitions are deferred to the next cycle. " +
      s"Controls the most expensive API operation during the sweep. Values below " +
      s"${IndexManagerV2.MinGcSweepMaxReads} are treated as ${IndexManagerV2.MinGcSweepMaxReads}, with a warning: " +
      s"each granular-lock sweep pass spends one read re-checking that the task still owns the partition's " +
      s"master lock before it deletes anything, so it needs at least one more to read a lock file."
  private val GC_SWEEP_MAX_READS_DEFAULT = IndexManagerV2.DefaultGcSweepMaxReads

  def addIndexSettingsToConfigDef(configDef: ConfigDef): ConfigDef =
    configDef
      .define(
        SEEK_MAX_INDEX_FILES,
        Type.INT,
        SEEK_MAX_INDEX_FILES_DEFAULT,
        Importance.LOW,
        SEEK_MAX_INDEX_FILES_DOC,
        "Sink Seek",
        1,
        ConfigDef.Width.LONG,
        SEEK_MAX_INDEX_FILES,
      )
      .define(
        INDEXES_DIRECTORY_NAME,
        Type.STRING,
        INDEXES_DIRECTORY_NAME_DEFAULT,
        Importance.LOW,
        INDEXES_DIRECTORY_NAME_DOC,
        "Sink Seek",
        2,
        ConfigDef.Width.LONG,
        INDEXES_DIRECTORY_NAME,
      )
      .define(
        ENABLE_EXACTLY_ONCE,
        Type.BOOLEAN,
        ENABLE_EXACTLY_ONCE_DEFAULT,
        Importance.LOW,
        ENABLE_EXACTLY_ONCE_DOC,
        "Sink Seek",
        3,
        ConfigDef.Width.NONE,
        ENABLE_EXACTLY_ONCE,
      )
      .define(
        EXACTLY_ONCE_COMMIT_MODE,
        Type.STRING,
        EXACTLY_ONCE_COMMIT_MODE_DEFAULT,
        // Case-insensitive so it agrees with CommitMode.fromString's lowercasing below --
        // a case-sensitive validator would silently reject "Batch"/"BATCH" before
        // fromString's case-insensitive parse ever ran.
        ConfigDef.CaseInsensitiveValidString.in(CommitMode.GranularName, CommitMode.BatchName),
        Importance.LOW,
        EXACTLY_ONCE_COMMIT_MODE_DOC,
        "Sink Seek",
        4,
        ConfigDef.Width.MEDIUM,
        EXACTLY_ONCE_COMMIT_MODE,
      )
      .define(
        GC_INTERVAL_SECONDS,
        Type.INT,
        GC_INTERVAL_SECONDS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        GC_INTERVAL_SECONDS_DOC,
        "Sink Seek",
        5,
        ConfigDef.Width.LONG,
        GC_INTERVAL_SECONDS,
      )
      .define(
        GC_BATCH_SIZE,
        Type.INT,
        GC_BATCH_SIZE_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        GC_BATCH_SIZE_DOC,
        "Sink Seek",
        6,
        ConfigDef.Width.LONG,
        GC_BATCH_SIZE,
      )
      .define(
        GC_SWEEP_ENABLED,
        Type.BOOLEAN,
        GC_SWEEP_ENABLED_DEFAULT,
        Importance.LOW,
        GC_SWEEP_ENABLED_DOC,
        "Sink Seek",
        7,
        ConfigDef.Width.NONE,
        GC_SWEEP_ENABLED,
      )
      .define(
        GC_SWEEP_INTERVAL_SECONDS,
        Type.INT,
        GC_SWEEP_INTERVAL_SECONDS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        GC_SWEEP_INTERVAL_SECONDS_DOC,
        "Sink Seek",
        8,
        ConfigDef.Width.LONG,
        GC_SWEEP_INTERVAL_SECONDS,
      )
      .define(
        GC_SWEEP_MIN_AGE_SECONDS,
        Type.INT,
        GC_SWEEP_MIN_AGE_SECONDS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        GC_SWEEP_MIN_AGE_SECONDS_DOC,
        "Sink Seek",
        9,
        ConfigDef.Width.LONG,
        GC_SWEEP_MIN_AGE_SECONDS,
      )
      .define(
        GC_SWEEP_MAX_READS,
        Type.INT,
        GC_SWEEP_MAX_READS_DEFAULT,
        ConfigDef.Range.atLeast(1),
        Importance.LOW,
        GC_SWEEP_MAX_READS_DOC,
        "Sink Seek",
        10,
        ConfigDef.Width.LONG,
        GC_SWEEP_MAX_READS,
      )
}
trait IndexSettings extends BaseSettings with IndexConfigKeys with LazyLogging {

  /**
   * The index settings, parsed once per config instance: a task reads them more than once while it
   * builds its config, and the warnings below must be logged once, not once per read.
   */
  def getIndexSettings: Option[IndexOptions] = indexSettings

  private lazy val indexSettings: Option[IndexOptions] = {
    val exactlyOnceEnabled = getBoolean(ENABLE_EXACTLY_ONCE)
    // commit.mode only has an effect when exactly-once is enabled -- with it disabled,
    // `indexOptions` is `None` below and carries no trace of what commit.mode was configured, so
    // this is the only point that can see (and warn about) a batch setting that will be ignored.
    if (!exactlyOnceEnabled && commitMode == CommitMode.Batch) {
      logger.warn(
        s"$EXACTLY_ONCE_COMMIT_MODE=${CommitMode.BatchName} has no effect because $ENABLE_EXACTLY_ONCE=false: " +
          s"exactly-once indexing is disabled, so there is no master lock to commit against in any mode.",
      )
    }
    Option.when(exactlyOnceEnabled)(
      IndexOptions(
        getInt(SEEK_MAX_INDEX_FILES),
        getString(INDEXES_DIRECTORY_NAME),
        getInt(GC_INTERVAL_SECONDS),
        getInt(GC_BATCH_SIZE),
        getBoolean(GC_SWEEP_ENABLED),
        getInt(GC_SWEEP_INTERVAL_SECONDS),
        getInt(GC_SWEEP_MIN_AGE_SECONDS),
        sweepMaxReads(exactlyOnceEnabled),
        commitMode,
      ),
    )
  }

  /**
   * The orphan sweep's per-pass read budget: the configured value, raised to
   * `IndexManagerV2.MinGcSweepMaxReads`. Below it a granular sweep pass, which keeps one read back for
   * its master-lock re-check, would read no lock at all and delete nothing while still looking healthy.
   * Values below the minimum are kept valid so existing configs still start. The warning is only for
   * configs where the granular sweep runs.
   */
  private def sweepMaxReads(exactlyOnceEnabled: Boolean): Int = {
    val configured: Int = getInt(GC_SWEEP_MAX_READS)
    val minimum   = IndexManagerV2.MinGcSweepMaxReads
    val effective = math.max(configured, minimum)
    if (
      effective != configured && exactlyOnceEnabled && getBoolean(GC_SWEEP_ENABLED) && commitMode == CommitMode.Granular
    ) {
      logger.warn(
        s"$GC_SWEEP_MAX_READS=$configured is below the minimum of $minimum the granular lock orphan sweep needs: " +
          "each pass spends one read re-checking that this task still owns the partition's master lock before it " +
          s"deletes anything, and needs at least one more to read a lock file. Using $effective. Set it to " +
          s"$minimum or more to remove this warning.",
      )
    }
    effective
  }

  private def commitMode: CommitMode = {
    val raw = getString(EXACTLY_ONCE_COMMIT_MODE)
    // ConfigDef.ValidString already rejects anything outside the enum, so this only fires for
    // callers that bypass ConfigDef validation entirely.
    CommitMode.fromString(raw).fold(msg => throw new ConfigException(EXACTLY_ONCE_COMMIT_MODE, raw, msg), identity)
  }
}
