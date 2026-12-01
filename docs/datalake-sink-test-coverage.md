# Datalake Sink ? Data Loss & Exactly-Once Test Diligence

Can this connector lose data? Can it duplicate records when running in exactly-once mode? This document
maps every relevant test in the datalake sink stack to the customer-facing question it answers, and is
the single place to audit the diligence behind those guarantees.

For the write-pipeline mechanics see [datalake-sinks-write-pipeline.md](datalake-sinks-write-pipeline.md).
For the two-tier lock and exactly-once design see [datalake-exactly-once-partitionby.md](datalake-exactly-once-partitionby.md).

---

## The two guarantees we test for

1. **No data loss.** Every Kafka record acknowledged by the connector is durably present in the
   configured cloud-storage path before its offset is committed back to Kafka. If anything between
   buffering and the offset commit fails, the offset is **not** advanced and the record is redelivered
   on the next attempt.
2. **No duplicates under exactly-once.** With `EXACTLY_ONCE` indexing enabled, the same Kafka record
   never appears twice at the final path ? even across task crashes, restarts, rebalances, or mid-commit
   failures. The two-tier lock (master lock + per-partition-key granular lock) plus the `shouldSkip`
   filter on replay together guarantee idempotence.
3. **Routing-independence under `commit.mode=batch`.** In the opt-in batch commit mode, guarantees 1
   and 2 hold **without** requiring the PARTITIONBY key to be a deterministic function of the record:
   all writers on a Kafka partition commit together through one master-lock CAS and deduplicate against
   a topic-partition-level floor. This closes the granular-mode silent-loss window under wall-clock
   SMTs. See the `commit.mode=batch` rows throughout this document and
   [`BatchCommitScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/BatchCommitScenarioTest.scala).

These guarantees hold for all three supported providers ? AWS S3, Google Cloud Storage, and Azure ADLS
Gen2 ? and the same scenarios are exercised against each provider's emulator (see
[Provider parity](#provider-parity) below).

---

## How we prove each guarantee

The diligence rests on three layers of evidence, every one of which runs on every CI build:

- **Failure-injection unit tests.** Every failure point between buffering and offset commit has a
  dedicated test that injects the failure, asserts the writer state, asserts that no offset advances
  past unflushed data, and asserts the recovery path. These run against an `InMemoryStorageInterface`
  test double, no infrastructure required.
- **Emulator integration tests.** The same scenarios run end-to-end against real provider emulators ?
  LocalStack for S3, `fake-gcs-server` for GCS, Azurite for Azure ADLS ? so provider-specific semantics
  (rename idempotence, eTag-conditional writes, 4xx mappings) are validated against the real SDK.
- **Provider-side idempotence tests.** A small set of unit tests pin the SDK-level rules the connector
  relies on (e.g. ADLS rename returning 404 with `source-missing + dest-present` narrows to `Right(())`,
  S3 KMS 400 errors are not silently masked).

The path each record takes is shown below. Every arrow has at least one failure-mode test behind it.
The dashed border on `Kafka offset commit` highlights the only stage owned by the Kafka Connect
framework rather than the connector ? see [What we explicitly do not test](#what-we-explicitly-do-not-test).

```mermaid
flowchart TD
    kafka([Kafka record]) --> put
    put[CloudSinkTask.put] --> recommit[recommitPending]
    recommit --> write[WriterManager.write]
    write --> buffer[Writer: buffer / format to staging file]
    buffer --> commit{commit policy met?}
    commit -- no --> buffer
    commit -- yes --> upload[Upload staging to temp blob]
    upload --> copy[Copy temp to final path]
    copy --> indexUpdate[Update granular + master lock]
    indexUpdate --> preCommit[preCommit returns globalSafeOffset]
    preCommit --> kafkaCommit([Kafka offset commit])

    subgraph recovery [Recovery path]
      open[IndexManagerV2.open: read master lock]
      open --> seekBack[seek consumer to master offset]
      seekBack --> replayPending[replay PendingState if present]
      replayPending --> sweep[sweepOrphanedLocks background GC]
    end

    put -.->|restart / rebalance| open

    classDef gap stroke-width:3px,stroke-dasharray:5
    class kafkaCommit gap
```

---

## Failure scenarios and customer outcomes

Each row below answers, for one failure shape, the only two questions a customer cares about:
**could a record be lost?** and **could a record be duplicated?** The answer in every row is **no**
(or **N/A** where the connector refuses to start the configuration at all ? see row 10), with the test
evidence cited so the reader can verify the assertion directly. Internal mechanics
(`PendingState`, `globalSafeOffset`, `shouldSkip`, etc.) are summarised in the **Recovery** column for
context; the deeper per-stage breakdown lives in the engineering appendix at the bottom of this file.

| # | Scenario | Could a record be lost? | Could a record be duplicated? | Recovery | Test evidence |
|---|---|---|---|---|---|
| 1 | The flush threshold has not been reached, so the writer is still buffering records on disk. | **No.** Data sits on local disk; `preCommit` returns `min(firstBufferedOffset)` so Kafka offsets do not advance past unflushed records. | **No.** No commit has been attempted; nothing is in cloud storage. | Buffering continues until the count / size / interval threshold fires. | [`WriterCommitManagerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerTest.scala) "commitFlushableWritersForTopicPartition should continue if no writers require flushing" (line 183); [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) "preCommit returns min(firstBufferedOffset) when writers have uncommitted data" (line 184) |
| 2 | The flush fired but the upload to cloud storage failed transiently (network blip, throttling, AccessDenied). | **No.** The local staging file is preserved; `preCommit` does not advance; the writer stays in `Uploading`. | **No.** No cloud-side state survives the failed attempt; the next retry uses a fresh `tempFileUuid` so a partially-uploaded blob cannot be confused for a successful one. | `recommitPending` retries on the next `put` with a new `tempFileUuid` until success. | [`WriterUploadRetryRecoveryTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterUploadRetryRecoveryTest.scala) "transient upload failure leaves writer in Uploading; recommitPending recovers without data loss" (line 108); [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) single-op `[Upload]` transient `NonFatal` (line 596); [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) `recommitPending` second-poll (line 666) and empty-poll (line 693) |
| 3 | Upload succeeded (the temp blob is now durable in cloud storage), but the rename to the final path failed. | **No.** The temp blob is still in cloud storage; the granular lock retains `PendingState=[Copy]` so the rename is replayed; `cleanUp(tp)` preserves master-lock state and `seekedOffsets` for in-place retry. | **No.** Provider rename narrows `source-missing + dest-present` to success on replay (S3, GCS, Azure); records past `committedOffset` are filtered by `shouldSkip`. | `ensureGranularLock` replays the pending Copy idempotently on the next `put` (LC-2451 same-instance retry) or on the next task restart ? both paths are tested. | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "should escalate mid-chain Copy failure to Fatal" (line 282); [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) "mid-chain Copy failure (FatalCloudSinkError) under error.policy=RETRY throws FatalConnectException, NOT RetriableException" (line 249); [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) crash-after-upload (line 167) and LC-2451 in-place rollback (line 483); GCS `mvFile` replay: [`GCPStorageStorageInterfaceTest`](../kafka-connect-gcp-storage/src/test/scala/io/lenses/streamreactor/connect/gcp/storage/GCPStorageStorageInterfaceTest.scala) "settle a retried move through the lookups when the lost copy had landed" and "fall back to the lookups once when getResult reports 412" |
| 4 | Legacy locks only: a lock written by an older version holds a Delete. Upload and rename to the final path both succeeded; only the cleanup delete of the temp blob failed. | **No.** The data is already at the final path. | **No.** The temp blob is already gone (the move removed it) and never participates in any future read. | Legacy locks only: a failed Delete is NonFatal. It is reached only through recovery, so it fails the task from `open()`, or is retried under RETRY inside `put()`. The same lock is then replayed. No new chain is built and no temp is orphaned (the move has already removed it). | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "processPendingOperations should skip further operations if delete fails" (line 165); [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "(c-legacy) PARTITIONBY: crash-after-Copy idempotence with a legacy [Copy, Delete] lock" (line 445) |
| 5 | The task crashed AFTER the rename succeeded but BEFORE the lock could be updated; on replay the source temp blob is gone and the destination already exists. | **No.** Bytes are at the final path; the master lock acts as the durable seek floor on restart. | **No.** Provider rename narrows the 404 to `Right(())` on every supported provider; replay does NOT re-write the file; redelivered records past `committedOffset` are filtered by `shouldSkip`. | `IndexManagerV2.open` reads the master lock, the consumer seeks back, and `ensureGranularLock` replays the remaining `PendingState` idempotently. | [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "crash after copy before final lock write: replay is idempotent and delivers once" (line 190); [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "ADLS crash-after-Copy" (line 86); "ADLS rename returns 404 source-missing/dest-present during a replay ? sink task does NOT throw fatal" (line 147); [`DatalakeStorageInterfaceTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/storage/DatalakeStorageInterfaceTest.scala) `mvFile` source-absent + dest-present idempotence; IT [`CoreSinkTaskTestCases`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/cloud/common/sink/CoreSinkTaskTestCases.scala) crash-after-Copy scenario per provider |
| 6 | Bytes have landed at the final path, but the conditional master-lock write that would advance the offset failed (eTag mismatch, transient cloud read-timeout). | **No.** Data is durable at the final path. | **No.** `preCommit` returns no offset for the affected partition; the high-watermark is NOT advanced; GC is skipped so granular locks survive for the next attempt. | The next `preCommit` cycle retries the master-lock write; `globalSafeOffset` is recomputed; recovery succeeds without data loss or duplication. | [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) "preCommit returns no offset when master lock update fails" (line 295); "preCommit does not advance high watermark on master lock failure" (line 311); "preCommit skips GC on master lock update failure" (line 423); [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "crash during master-lock CAS: a stale-eTag write fails fenced, recovery succeeds" (line 189); [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "preCommit returns no offset when updateMasterLock fails (fencing)" (line 447) |
| 7 | The local staging file is missing during a live commit (e.g. ephemeral pod disk wiped). | **No.** The records are still in Kafka; on restart the master-lock seek-back redelivers them and a new staging file is written from the redelivered batch. | **No.** Nothing was written to cloud storage from the failed attempt; there is no prior cloud-side state to deduplicate against. | `escalateOnCancel=true` raises `FatalCloudSinkError` under all error policies (RETRY, NOOP, THROW); the task fails fast, Connect restarts it, and the master lock governs the seek-back. | [`WriterUploadRetryRecoveryTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterUploadRetryRecoveryTest.scala) "missing local file (live commit) escalates to FatalCloudSinkError" (line 114); "recommitPending after staging-dir wipe escalates to FatalCloudSinkError (SECOND live-escalate entry point)" (line 128); [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) live-commit policy matrix (lines 114?146), rollback chain (line 148), preCommit non-advancement IndexManagerV2 + NoIndexManager (lines 164, 174); IT [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "fail fast when staging directory is deleted mid-commit (Azure parity)" (line 206) |
| 8 | The connector's `preCommit` succeeded, but the Kafka broker rejected the subsequent consumer-group offset commit (broker error, ISR loss). | **No.** Bytes are durable at the final path; the master lock has the new `committedOffset`. Kafka redelivers the records on the next poll and the master lock acts as the seek floor on restart. | **No.** Records past `committedOffset` are filtered by `shouldSkip` on replay; HWM monotonicity prevents the next `preCommit` from regressing below the failed offset. | **Stage owned by the Kafka Connect framework** ? see [What we explicitly do not test](#what-we-explicitly-do-not-test). The connector's invariants (HWM monotonicity + master-lock seek floor) make at-least-once redelivery the worst case. | [`WriterManagerOffsetInvariantsScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerOffsetInvariantsScenarioTest.scala) HWM monotonicity (9 tests, lines 436?576); [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "HWM initialization from master lock prevents master lock regression across restarts" (line 1232) |
| 9 | Writer A flushes (selective commit) while writer B on the same topic-partition is still buffering and not yet flushable. | **No.** `WriterManager.getOffsetAndMeta` clamps `globalSafeOffset` at writer B's `firstBufferedOffset` because B is part of the BarrierSet. Kafka offsets cannot advance past unflushed records on the same TP. | **No.** On crash + replay, the consumer is rewound to the bounded floor; writer A's already-committed records are filtered by `shouldSkip` against A's granular lock; writer B's records are processed for the first time. | Selective commit at trigger time, BarrierSet at `preCommit` time. The two are decoupled ? commit selection can be selective without weakening the offset-advancement contract. | [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) "preCommit barrier respects unflushed sibling after selective commit (single TP)"; "HWM never regresses across selective commit + idle eviction + re-creation of a sibling writer"; "preCommit barrier holds across consecutive selective commit cycles"; [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "selective commit: sibling buffered records replay correctly after crash; no data loss, no duplication"; [`WriterManagerOffsetInvariantsScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerOffsetInvariantsScenarioTest.scala) "selective commit: high-offset writer flushes repeatedly while low-offset sibling stays buffered; HWM monotonicity holds" and "selective commit + idle eviction: HWM never regresses across selective commit, sibling eviction, and re-opening"; [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "selective commit (PARTITIONBY): pk-a commits across multiple cycles while pk-b only commits at the end" and "crash mid-cycle on pk-a leaves pk-b's earlier durable state intact" |
| 10 | `PARTITIONBY` uses a `_header.<name>` field injected by a known wallclock SMT (`InsertWallclockHeaders`, `InsertRollingWallclockHeaders`, `InsertWallclock`, `InsertRollingWallclock`, `InsertWallclockDateTimePart` from `kafka-connect-smt`) while exactly-once is enabled and commit mode is at its default, `granular`. Without this check the header value ? and therefore the partition key ? changes on replay (see [Prerequisite: Deterministic Partition Keys](datalake-exactly-once-partitionby.md#prerequisite-deterministic-partition-keys)), which can silently drop, duplicate, or misplace the replayed record. | **N/A ? the task never starts.** `CloudSinkBucketOptions` fails config construction with a `ConfigException` before any writer is created. | **N/A ? the task never starts.** | None needed: the connector refuses to run this configuration. The operator must set `commit.mode=batch` (the supported fix ? see [Partition-batch commit mode](datalake-exactly-once-partitionby.md#partition-batch-commit-mode-commitmodebatch)), partition by a deterministic key, or set `connect.<prefix>.exactly.once.enable=false`. The check does not fire when commit mode is `batch`, since batch mode's topic-partition-level dedup floor does not depend on key determinism. | [`WallclockPartitionKeyValidatorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/config/WallclockPartitionKeyValidatorTest.scala); [`S3SinkConfigDefBuilderTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/sink/config/S3SinkConfigDefBuilderTest.scala), [`GCPStorageGCPStorageSinkConfigDefBuilderTest`](../kafka-connect-gcp-storage/src/test/scala/io/lenses/streamreactor/connect/gcp/storage/sink/config/GCPStorageGCPStorageSinkConfigDefBuilderTest.scala) and [`DatalakeSinkConfigDefBuilderTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/sink/config/DatalakeSinkConfigDefBuilderTest.scala) "raise an exception when PARTITIONBY uses a header from a wallclock SMT with exactly-once enabled and granular commit mode" / "not raise an exception for a wallclock SMT when commit.mode is batch" |

For the per-stage breakdown with explicit `covered / partial / gap` verdicts and the full list of tests
per stage, see the [Pipeline failure mosaic](#pipeline-failure-mosaic) in the engineering appendix.

---

## Provider parity

The same scenarios run against every supported provider's emulator. "shared IT" means the scenario lives
in `CoreSinkTaskTestCases` and is executed by each provider's binding class; "provider unit" means a
provider-specific unit-level test.

| Scenario | S3 | GCS | Azure |
|---|---|---|---|
| Crash-after-Copy SinkTask replay (source absent + dest present ? idempotent) | shared IT | shared IT | shared IT + [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "ADLS crash-after-Copy" (line 86) and "ADLS rename returns 404 source-missing/dest-present during a replay ? sink task does NOT throw fatal" (line 147) |
| Staging directory wiped mid-commit ? fail-fast | ? | ? | [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "fail fast when staging directory is deleted mid-commit (Azure parity)" (line 206) |
| Tombstone bytes format | shared IT | shared IT (parity) | shared IT |
| Avro / JSON / Parquet envelope write | shared IT | shared IT | shared IT |
| `mvFile` 404 idempotence | provider unit | ? | provider unit |
| `mvFile` 403/409 non-masking | ? | ? | provider unit |
| `mvFile` permanent error (KMS/400) | provider unit | ? | ? |
| Schema optimization (Parquet) | IT | IT | ? |

GCS and Azure do not have a dedicated unit-level `mvFile` test for the KMS/permanent-error case; only S3
covers it today. The `staging directory wiped mid-commit` scenario is currently exercised only on Azure;
the recovery path is shared across providers, so a parallel test on S3/GCS would be a low-cost parity
addition.

---

## What we explicitly do not test

We are transparent about coverage gaps. The items below are NOT directly simulated, with an explanation
of why each gap is acceptable for the data-loss / no-duplicate guarantees.

| Scenario | Why we do not test it directly | Why it is acceptable |
|---|---|---|
| **Kafka broker offset commit failures.** The framework-side step that runs after `SinkTask.preCommit` returns. | This commit is owned by the Kafka Connect framework, not the connector. The boundary is outside what the connector code can intercept. | The connector enforces two invariants that together convert any framework-side failure into safe at-least-once redelivery: (1) `globalSafeOffset` HWM monotonicity (9 tests in [`WriterManagerOffsetInvariantsScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerOffsetInvariantsScenarioTest.scala) lines 436?576), so the next `preCommit` returns an offset ? the failed one; (2) the master lock acts as a durable seek floor on restart ([`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "HWM initialization from master lock prevents master lock regression across restarts" line 1232). No record is permanently lost or silently duplicated. |
| **PARTITIONBY paths longer than the provider's key-length limit.** | The byte/character rule differs by provider (S3/GCS-flat: 1024 bytes UTF-8; ADLS Gen2: 1024 characters; GCS-HNS: 512+512 split), so a single connector-side check would either over-reject or under-reject. | The cloud SDK rejects the request with a 4xx, the connector maps the resulting `UploadError` to `FatalCloudSinkError` via `ensureGranularLock` / `updateForPartitionKey`, and **no data is written**. The operator sees the SDK error message instead of a connector-authored "PARTITIONBY too long" error ? the safety property (no silent loss, no partial write) is unchanged. Documented as an operator contract. |
| **Key-length enforcement in `InMemoryStorageInterface`.** | The unit-test double is intentionally lenient because each real provider has a different limit (byte vs character). Enforcing one rule in the double would diverge from at least one provider. | Production-side fatal mapping for over-long keys is covered indirectly by the integration tests against the real emulators, which use the actual SDK rules. |

### `commit.mode=batch` residuals (documented, not fixed)

Batch mode removes granular-mode silent loss under non-deterministic keys but explicitly does **not** address the following (see [`datalake-exactly-once-partitionby.md`](./datalake-exactly-once-partitionby.md#known-residuals)):

| Residual | Why it is acceptable |
|---|---|
| **Misplacement** under wall-clock keys for batches that never reached the CAS. | Records buffered under one wall-clock key and replayed under another still land in the later bucket. Batch mode removes *loss*, not *misplacement*; the operator contract for temporal correctness is unchanged. |
| **Non-atomic visibility** of a batch's N files. | The N copies are applied sequentially, so a reader can observe a partially-visible batch between the first and last copy. Each file is individually complete; no partial file is ever visible. |
| **Up to N orphan temps** per failed attempt (fenced, rebalanced or partially staged; a retry also orphans each re-staged writer's old temp). | Reaped by the `.temp-upload` orphan sweep once unreferenced and older than `gc.sweep.min.age.seconds`: at every `open()`, and periodically when `gc.sweep.enabled` is set. The periodic pass visits only partitions with a committed master offset, so a never-committed partition's orphans are reaped only at `open()`. Temps are never read and never at a final path. |
| **Granular-mode zombie creating a brand-new key** after the new owner's snapshot. | Mitigated by the stop-first switch procedure; same residual class the current design already carries. |
| **GCS `mvFile` ignores the source eTag.** | Temp-path uniqueness (the `batchUuid` segment) is load-bearing for correctness on GCS; guaranteed by construction in `Writer.stage`. |

---

# Test inventory (engineering reference)

The sections below are the per-stage engineering view used by the connector team to maintain coverage
and to catch regressions quickly. Customer evaluators can stop at the previous section; the material
below is the full, line-numbered audit trail behind each guarantee.

## Pipeline failure mosaic

This section walks the commit pipeline stage by stage and answers, for each stage, "what failure shapes
are exercised, what is the recovery path, and which tests pin them?"

The pipeline a writer traverses on every commit is:

```mermaid
flowchart LR
    A([A. Writer needs to commit<br/>flush threshold met]) --> B
    B([B. Upload<br/>staging -> .temp-upload/uuid]) --> C
    C([C. Copy<br/>.temp-upload/uuid -> final path]) --> E
    C -.-> D
    D([D. Delete, legacy locks only<br/>remove .temp-upload/uuid]) -.-> E
    E([E. IndexUpdate<br/>granular lock CAS:<br/>clear PendingState,<br/>advance committedOffset]) --> F
    F([F. preCommit<br/>master-lock CAS<br/>+ schedule GC]) --> G
    G([G. Kafka offset commit<br/>framework-driven]) --> H
    H([H. Restart and seek<br/>universal fallback])

    classDef gap stroke-width:3px,stroke-dasharray:5
    class G gap
```

Stages drawn with a dashed border are coverage gaps ? see [What we explicitly do not test](#what-we-explicitly-do-not-test).

The matrix below uses three verdicts: `covered` (one or more dedicated tests pin the failure shape and recovery),
`partial` (closely related tests exist but the exact stage failure in isolation is not asserted), `gap` (no test).

### Stage A ? Writer needs to commit (flush threshold met)

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| Count / size / interval flush threshold reached on at least one writer for a TP ? only the writers matching the trigger commit; `globalSafeOffset` correctness comes from the BarrierSet in `getOffsetAndMeta`, not from fan-out. Schema rollover remains an explicit full-TP fan-out path. | `WriterCommitManager.commitFlushableWriters` / `commitFlushableWritersForTopicPartition` selectively commit writers where `shouldFlush == true`; `commitForTopicPartition` is the only full-fan-out path and is reserved for schema rollover | [`WriterCommitManagerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerTest.scala) (selective-commit cases: "commitPending commits only Uploading writers", "commitFlushableWriters commits only flushable writers", "commitFlushableWritersForTopicPartition commits only TP-A flushable writer", "commitFlushableWritersForTopicPartition does not iterate writers on other TPs"); rollover regression-pin "commitForTopicPartition commits ALL writers on TP-A regardless of state"; [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "selective commit: rollover still flushes every TP writer (full fan-out preserved for schema changes)"; [`commit/CommitPolicyTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/CommitPolicyTest.scala); [`commit/CountTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/CountTest.scala); [`commit/FileSizeTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/FileSizeTest.scala); [`commit/IntervalTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/IntervalTest.scala); IT KCQL `flush.count=1` in [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) | covered |
| Any writer in the selective-commit set fails its commit | The whole commit call returns `Left(error)` so `handleErrors` can classify it correctly; sibling success persists durably; non-selected writers are not touched | `WriterCommitManagerTest` aggregated-error cases on multiple Uploading writers (line 92) and multiple flushable writers (line 206); plus the original full-fan-out `commitForTopicPartition` aggregation tests (lines 121, 145, 164) | covered |
| Time-flush fires for an idle writer (no buffered records, `NoWriter` state) | `commit` is a no-op; `processPendingOperations` is NOT called; no temp blob is written | [`WriterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterTest.scala) "time-flush with no records (NoWriter state) ? commit is a no-op" (line 753) | covered |

### Stage B ? Upload (staging file ? `.temp-upload/<uuid>`)

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| Transient `UploadFailedError` (network, throttling, AccessDenied) | Returned as `NonFatalCloudSinkError`; writer stays in `Uploading`; staging file preserved on disk; `recommitPending` retries on next `put` with a NEW `tempFileUuid` (no cloud-side state from the failed attempt) | [`WriterUploadRetryRecoveryTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterUploadRetryRecoveryTest.scala) "transient upload failure leaves writer in Uploading; recommitPending recovers without data loss" (line 108); [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "single-op `[Upload]` chain + transient `UploadFailedError` returns `NonFatalCloudSinkError`, not Fatal (NoIndexManager regression guard)" (line 596); "transient Upload `NonFatal` propagated as-is in multi-step chain (no escalation, no `fnIndexUpdate`)" (line 194); "`UploadFailedError` (AccessDeniedException simulation) classified as `NonFatalCloudSinkError`, not Fatal" (line 774); [`WriterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterTest.scala) "Upload transient failure (e.g. OS-locked staging file) returns `NonFatalCloudSinkError`; writer stays in Uploading" (line 681); [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) `recommitPending` second-poll completion (line 666); empty-poll still triggers `recommitPending` (line 693); each `Writer.commit` attempt generates a distinct `tempFileUuid` (line 730) | covered |
| `NonExistingFileError` (staging file gone) ? live commit, `escalateOnCancel=true` | `escalateLiveCancel`: best-effort `fnIndexUpdate(committedOffset, None)` then returns `Left(FatalCloudSinkError)`; writer STAYS in `Uploading` until `cleanUp(tp)` ? `Writer.close()`; task fails under all error policies (RETRY does NOT wrap in `RetriableException`); on restart `IndexManagerV2.open` reads master lock and consumer seeks back | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "with escalateOnCancel=true, NonExistingFile on Upload escalates to Fatal with rich message" (line 317); "with escalateOnCancel=true, fnIndexUpdate failure does NOT mask the Fatal" (line 363); "single-op `[Upload]` (NoIndexManager path) escalates Fatal on NonExistingFileError" (line 459); PARTITIONBY first-commit variants with `committedOffset=None` (lines 514, 559); [`WriterUploadRetryRecoveryTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterUploadRetryRecoveryTest.scala) "missing local file (live commit) escalates to FatalCloudSinkError" (line 114); structural pin "Writer.commit always passes escalateOnCancel=true" non-PARTITIONBY + PARTITIONBY (lines 120, 124); "recommitPending after staging-dir wipe escalates to FatalCloudSinkError (SECOND live-escalate entry point)" (line 128); multi-pk fatal-isolation (lines 203, 337); "NoIndexManager ? writer in Uploading whose staging file is gone fails fast" (line 904); [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) live-commit policy matrix (lines 114?146); rollback chain clears `WriterManager` writer state (line 148); does NOT advance `preCommit` for either `IndexManagerV2` or `NoIndexManager` (lines 164, 174); mixed-batch isolation to fatal TPs (line 188) | covered |
| `NonExistingFileError` ? dead-worker recovery, `escalateOnCancel=false` | Graceful clear: `fnIndexUpdate(oldCommittedOffset, None)` clears `PendingState`; returns `Right(oldCommittedOffset)`; `toNoWriter(oldCommittedOffset)` does NOT advance `committedOffset`; consumer re-delivers records | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "gracefully clears pending state when first Upload fails with NonExistingFileError (dead-worker recovery)" (line 240); "should clear pending state via fnIndexUpdate when last op upload fails due to missing files" (line 106); "escalateOnCancel=false on single-op `[Upload]` gracefully clears" (line 491) | covered |
| 0-byte staging file uploaded | Chain completes normally; `processPendingOperations` does not crash | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "Upload of a 0-byte staging file completes the chain" (line 734) | covered |
| Successful Upload returns a fresh eTag | New eTag is propagated into the subsequent `CopyOperation` (NOT the original placeholder). A legacy chain also propagates it into its `DeleteOperation` | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "successful Upload propagates the new eTag to the subsequent CopyOperation and DeleteOperation" (line 627) | covered |

### Stage C ? Upload OK, Copy fails (the last step of the chain)

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| `mvFile` returns `Left(FileMoveError)` (Upload already wrote `.temp-upload/<uuid>` durably) | Always `FatalCloudSinkError` regardless of `escalateOnCancel`; `cleanUp(tp)` closes writers, evicts granular cache, preserves master-lock state and `seekedOffsets`; granular lock retains `PendingState=[Copy]` referencing the still-present temp blob | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "should escalate mid-chain Copy failure to Fatal" (line 282); "escalateOnCancel=true does NOT change Copy/Delete error classification (mid-chain Copy still Fatal)" (line 414); "escalateOnCancel=true does NOT change last-op Copy error classification (Fatal, asymmetric with last-op Delete)" (line 669), which pins the Copy as the last step of the new chain; "transient Copy failure escalates Fatal immediately (single mvFile call, no in-process retry; mirror dichotomy with transient Upload)" ? pins the deliberate Copy-vs-Upload retry-policy dichotomy; end-to-end [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) "mid-chain Copy failure (FatalCloudSinkError) under error.policy=RETRY throws FatalConnectException, NOT RetriableException" (line 249) ? also asserts the `.temp-upload` blob is still present in storage for crash-recovery | covered |
| Crash after Upload, before Copy: task restarts | `IndexManagerV2.open` reads master + granular locks; `ensureGranularLock` detects `PendingState=[Copy]`; `resolveAndCacheGranularLock` replays the Copy against the still-present `.temp-upload/<uuid>`; consumer re-delivers any records past the master `committedOffset` and they are deduped via `shouldSkip` | [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "crash after upload before copy: replay completes pending op and delivers once" (line 167); "PARTITIONBY: Copy pending recovery resolves via ensureGranularLock (resolveAndCacheGranularLock path)" (line 375); "non-PARTITIONBY: Copy failure returns FatalCloudSinkError and no temp blob is orphaned after recovery" (line 800); "PARTITIONBY: crash-after-Copy idempotence: recovery does not escalate when source absent and dest present" (line 399); "(c-legacy) PARTITIONBY: crash-after-Copy idempotence with a legacy [Copy, Delete] lock" (line 445) | covered |
| LC-2451 in-place rollback (no restart): `cleanUp(tp)` runs; Connect retries `put` on the SAME task instance | Next `put` ? `createWriter` ? `ensureGranularLock` detects the persisted `PendingState`, completes the Copy BEFORE the writer accepts new records; `preCommit` advances afterwards; no duplication | [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "(LC-2451): retry on same task instance completes [Copy] PendingState after cleanUp; no duplication; preCommit advances" (line 483) | covered |
| Provider-level idempotence on the replay Copy: the source `.temp-upload/<uuid>` is absent because a previous instance already moved it, dest is present | `mvFile` source-absent + dest-present narrows to `Right(())` at the storage layer; replay does not escalate | [`AwsS3StorageInterfaceTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3StorageInterfaceTest.scala); [`DatalakeStorageInterfaceTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/storage/DatalakeStorageInterfaceTest.scala); IT [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "ADLS rename returns 404 source-missing/dest-present during a replay ? sink task does NOT throw fatal" (line 147); IT `CoreSinkTaskTestCases` crash-after-Copy scenario per provider | covered |

### Stage D ? Delete fails (last op), legacy locks only

New chains have no Delete step: the move already removes the temp. Locks written by older versions may hold `[Copy, Delete]` or `[Delete]`. Recovery still runs the Delete, and a 404 counts as success.

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| `deleteFile` returns `Left(FileDeleteError)` on the last op of a legacy lock | Legacy locks only: a failed Delete is NonFatal. It is reached only through recovery, so it fails the task from `open()`, or is retried under RETRY inside `put()`. The same lock is then replayed. No new chain is built and no temp is orphaned (the move has already removed it). | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "processPendingOperations should skip further operations if delete fails" (line 165); "escalateOnCancel=true does NOT change Copy/Delete error classification (last-op Delete still NonFatal)" (line 437) | covered |
| Crash after Copy, before Delete, on a legacy lock | The legacy lock (`[Copy, Delete]` or `[Delete]`) persists; on restart `ensureGranularLock` replays the Copy and then the Delete; the temp is already gone and the dest blob is already at the final path, so the Delete is a 404 (counted as success) and there is no duplication | [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "(c-legacy) PARTITIONBY: crash-after-Copy idempotence with a legacy [Copy, Delete] lock" (line 445) | covered |

### Stage E (live chain) ? Upload + Copy OK, granular `IndexUpdate` (final lock CAS) fails

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| Upload + Copy OK | The chain is `[Upload, Copy]`. `Writer.commit` builds no `DeleteOperation`. `processPendingOperations` makes exactly two index updates: W-pending (`PendingState([Copy(eTag = upload's eTag)])` at the committed offset), then W-commit (`(pendingOffset, None)`). `deleteFile` is never called | [`WriterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterTest.scala) "commit with indexing enabled builds an [Upload, Copy] chain with no Delete" (line 687); [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "[Upload, Copy] chain with escalateOnCancel=true makes two index updates and no deleteFile call" (line 895) | covered |
| Both storage operations succeeded; only the FINAL `fnIndexUpdate` (W-commit: clear `PendingState`, advance `committedOffset`) fails (e.g. eTag mismatch) | The lock keeps `PendingState=[Copy]`; `committedOffset` does not advance; on restart `open()` replays the Copy: `mvFile` finds the source gone and the destination present and returns success, then W-commit runs. Records are delivered once and the temp is gone | [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "crash after copy before final lock write: replay is idempotent and delivers once" (line 190) | covered |

### Stage E (legacy chain) ? Upload + Copy + Delete OK, granular `IndexUpdate` (final lock CAS) fails

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| Legacy chain: all three storage operations succeeded; only the FINAL `fnIndexUpdate` (clear `PendingState`, advance `committedOffset`) returns `Left` (e.g. eTag mismatch from a concurrent task or transient cloud read-timeout) | Producer retains a granular lock with stale `PendingState=[]` semantics until the next commit refreshes it; `committedOffset` does not advance in cloud (in memory it does NOT advance either because `processPendingOperations` returns the `Left`); `preCommit` will not surface a new offset; on restart, master-lock seek-back replays records that are already at the final path ? duplicates filtered by `shouldSkip` against the granular lock | [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) "Stage E: final fnIndexUpdate failure after Upload+Copy+Delete success propagates Left; committedOffset does not advance" (pins the success-arm `Left`-propagation contract in `processOperations` line 230) | covered |

### Stage F ? IndexUpdate OK, master-lock `preCommit` write fails

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| `WriterManager.preCommit` runs `updateMasterLock` and the eTag-conditional write fails | `preCommit` returns no offset for that TP; HWM is NOT advanced; GC of obsolete granular locks is skipped (so granular locks survive for the next attempt); on next `preCommit` call, `globalSafeOffset` is recomputed and a fresh `updateMasterLock` is attempted | [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) "preCommit returns no offset when master lock update fails" (line 295); "preCommit does not advance high watermark on master lock failure" (line 311); "preCommit skips GC on master lock update failure" (line 423); end-to-end [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "preCommit returns no offset when updateMasterLock fails (fencing)" (line 447); harness-level [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "crash during master-lock CAS: a stale-eTag write fails fenced, recovery succeeds" (line 189) | covered |
| Master-lock cache miss (zombie task) on `updateMasterLock` or `updateForPartitionKey` | Returns `FatalCloudSinkError` WITHOUT any I/O ? fences out the zombie before it can write | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) zombie-fencing guards on `updateMasterLock` and `updateForPartitionKey` | covered |

### Stage G ? preCommit OK, Kafka offset commit fails

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| `SinkTask.preCommit` returned an advanced offset to Kafka Connect, but the framework's subsequent consumer-group offset commit fails (broker error, ISR loss, etc.) | The connector relies on two invariants: (1) `globalSafeOffset` HWM monotonicity, so the NEXT `preCommit` returns an offset that is ? the failed one, and Connect retries the framework-level commit on the next cycle; (2) the master lock as the durable seek floor ? on restart, `IndexManagerV2.open` reads the master lock and seeks the consumer back, so any record up to the last successful master-lock write is idempotently replayable | **Not simulated** ? the Kafka commit step is owned by the Connect framework. Indirect coverage via the two invariants: [`WriterManagerOffsetInvariantsScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerOffsetInvariantsScenarioTest.scala) (9 tests at lines 436?576: HWM holds across eviction, rebalance, retry, multi-TP interleaving, long monotone sequences); [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "HWM initialization from master lock prevents master lock regression across restarts" (line 1232); [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) `open` + master-lock read tests | gap (out-of-scope; framework concern) |

### Stage H ? Restart and seek (universal fallback)

| Failure shape | Recovery path | Test(s) | Verdict |
|---|---|---|---|
| Task fails for any reason (Fatal, retry budget exhausted, JVM crash, container kill) | Connect schedules a restart; `CloudSinkTask.open()` ? `IndexManagerV2.open()` reads the master lock; `context.offset(tp, committedOffset)` seeks the consumer back; any in-flight `PendingState` is replayed; records re-delivered are deduped via `shouldSkip` against the granular and master locks | IT crash-after-Copy via `CoreSinkTaskTestCases` (S3, GCS, Azure); harness rebalance and two-TP independence: [`ExactlyOnceScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExactlyOnceScenarioTest.scala) "rebalance mid-progress: master-lock state survives, K does not regress" (line 210); "two TPs progress independently end-to-end" (line 228); [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) "crash recovery: committed writer's records are skipped, uncommitted writer's records are reprocessed" (line 78) | covered |
| Azure ADLS rename returns 404 during a replay (source-missing / dest-present after a previous instance moved the temp blob) | Provider narrowing converts the 404 into `Right(())`; replay completes the chain idempotently | [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "ADLS crash-after-Copy: replay with source missing and dest present completes idempotently" (line 86); "ADLS rename returns 404 source-missing/dest-present during a replay ? sink task does NOT throw fatal; completes the chain" (line 147) | covered |
| Staging directory wiped (e.g. ephemeral pod disk lost) DURING a live commit | `recommitPending` detects `NonExistingFileError` on the next `put`; live-escalate path raises `FatalCloudSinkError` ? task fails fast ? restart re-seeks from master lock and re-delivers records | [`AzureDatalakeReplayScenariosTest`](../kafka-connect-azure-datalake/src/it/scala/io/lenses/streamreactor/connect/datalake/sink/AzureDatalakeReplayScenariosTest.scala) "fail fast when staging directory is deleted mid-commit (Azure parity)" (line 206) | covered |
| Post-success staging-file local delete fails (hygiene step after `toNoWriter`) | Logged at WARN and swallowed; cloud commit already complete; no impact on offsets | [`WriterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterTest.scala) "post-success local staging-file delete failure does not promote to fatal" (line 602); `Uploading.toNoWriter(None)` `orElse` safety net (line 574) | covered |

---

## Default-path coverage

### Stage 1 ? Record arrival, buffering, and formatting

| Test file | What is verified |
|---|---|
| [`WriterCommitManagerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerTest.scala) | `commitFlushableWritersForTopicPartition` flushes writers that satisfy the commit policy and returns accurate offset metadata |
| [`WriterManagerCreatorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/WriterManagerCreatorTest.scala) | `WriterManager` factory wiring from connector config |
| [`commit/CommitPolicyTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/CommitPolicyTest.scala) | Count-, size-, and interval-based flush thresholds combined |
| [`commit/CountTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/CountTest.scala) | `FlushCount` policy in isolation |
| [`commit/FileSizeTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/FileSizeTest.scala) | `FlushSize` policy in isolation |
| [`commit/IntervalTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/commit/IntervalTest.scala) | `FlushInterval` policy in isolation |
| [`naming/CloudKeyNamerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/naming/CloudKeyNamerTest.scala) | PARTITIONBY key generation from field values |
| [`naming/FileExtensionNamerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/naming/FileExtensionNamerTest.scala) | File extension derivation from format |
| [`naming/FileNamerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/naming/FileNamerTest.scala) | Full object-key construction for padded partitions and offsets |
| [`transformers/TopicsTransformersTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/transformers/TopicsTransformersTest.scala) | Per-topic transformer chain wiring |
| [`transformers/EnvelopeWithSchemaTransformerTests`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/transformers/EnvelopeWithSchemaTransformerTests.scala) | Envelope wrapping with schema |
| [`transformers/SchemalessEnvelopeTransformerTests`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/transformers/SchemalessEnvelopeTransformerTests.scala) | Envelope wrapping without schema |
| [`conversion/ToAvroDataConverterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/conversion/ToAvroDataConverterTest.scala) | SinkData ? Avro GenericRecord conversion |
| [`conversion/ToJsonDataConverterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/conversion/ToJsonDataConverterTest.scala) | SinkData ? JSON conversion |
| [`optimization/AttachLatestSchemaOptimizerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/optimization/AttachLatestSchemaOptimizerTest.scala) | Latest-schema attachment optimization for Parquet |
| [`extractors/SinkDataExtractorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/extractors/SinkDataExtractorTest.scala) | Field extraction from SinkData for PARTITIONBY |

### Stage 2 ? Writer.commit + staging file lifecycle

| Test file | What is verified |
|---|---|
| [`WriterTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterTest.scala) | `shouldSkip` truth tables across `NoWriter` / `Writing` / `Uploading`; `shouldRollover` and `schemaHasChanged`; `close()` semantics per state; `Uploading.toNoWriter(None)` `orElse` safety net (line 574); post-success staging-file delete failure does not promote to fatal (line 602); OS-locked staging file simulation returns `NonFatal` and stays in `Uploading` (line 681); 0-byte time-flush in `NoWriter` is a no-op and does not call `processPendingOperations` (line 753) |
| [`WriterUploadRetryRecoveryTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterUploadRetryRecoveryTest.scala) | Transient `UploadFailedError` recovers via `recommitPending` without data loss (line 108); missing staging file on live commit escalates to `FatalCloudSinkError` and writer stays in `Uploading` for `cleanUp` (line 114); structural pin that `Writer.commit` always passes `escalateOnCancel=true` for both PARTITIONBY and non-PARTITIONBY (lines 120, 124); `recommitPending` is the SECOND live-escalate entry point (line 128); multi-pk Fatal-isolation on the same TP ? sibling pk's success persists durably (lines 203, 337); `NoIndexManager` writer in `Uploading` with missing staging file fails fast on `Writer.commit`, `committedOffset` does not advance (line 904) |

### Stage 3 ? Upload ? Copy chain (PendingOperationsProcessors)

| Test file | What is verified |
|---|---|
| [`PendingOperationsProcessorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/PendingOperationsProcessorsTest.scala) | 24 tests pinning the `Upload ? Copy` chain semantics and the legacy `Delete` arm: multi-step happy path with index update; the `[Upload, Copy]` chain makes two index updates and never calls `deleteFile`; eTag propagation from `Upload` into `Copy` (and, for a legacy chain, `Delete`); mid-chain `Copy` failure escalates to `FatalCloudSinkError`; last-op `Copy` failure classified as `Fatal`, last-op `Delete` failure (legacy locks only) classified as `NonFatal` (chain abandoned, data durable); single-op `[Upload]` (`NoIndexManager` path) success and transient-`UploadFailedError` `NonFatal` propagation; `escalateOnCancel=true` vs `false` matrix on `NonExistingFileError` (live-commit Fatal vs dead-worker graceful clear); PARTITIONBY first-commit Fatal with `committedOffset=None`; `fnIndexUpdate` failure on the live-cancel path does NOT mask the underlying `Fatal`; 0-byte staging file completes the chain; `AccessDeniedException` simulation classified as `NonFatal`, not Fatal |

### Stage 4 ? Index / two-tier lock (IndexManagerV2)

| Test file | What is verified |
|---|---|
| [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) | `open`, `ensureGranularLock`, `updateMasterLock`, `updateForPartitionKey`, `cleanUpObsoleteLocks`, `sweepOrphanedLocks`, `drainGcQueue`, collision detection, marker-file parsing, very-long key documentation |
| [`IndexManagerV1Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV1Test.scala) | V1 (single-lock-per-partition) seek and update behaviour; migration path |
| [`IndexManagerErrorsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerErrorsTest.scala) | Pinning of the user-facing error messages emitted by `IndexManagerErrors.corruptStorageState` and `IndexManagerErrors.fileDeleteError` (text-only assertions) |
| [`NoIndexManagerTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/NoIndexManagerTest.scala) | `NoIndexManager` (indexing disabled): always returns `Right`, no storage calls |
| [`IndexModelTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexModelTest.scala) | `IndexFile` JSON round-trip with embedded `PendingState` (single test asserts both the exact JSON shape and the decoded equality) |

### Stage 5 ? preCommit and offset invariants

| Test file | What is verified |
|---|---|
| [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) | 28 tests covering `preCommit` mechanics: `globalSafeOffset` is `min(firstBufferedOffset)` with active writers and `max(committed)+1` when all idle; HWM initialisation from master lock; `preCommit` returns no offset when master-lock update fails (line 295); HWM does NOT advance on master-lock failure (line 311); GC is skipped on master-lock failure (line 423); HWM never regresses across eviction or `cleanUp` + retry (lines 335, 369, 482); `cleanUp` preserves master-lock state but resets HWM and evicts writers (line 458); non-PARTITIONBY writers skip `updateMasterLock` (line 520); idle-writer eviction is TP-scoped and excludes active writers (lines 564, 616, 794); long-monotone-sequence regression guard (line 682) |
| [`WriterManagerOffsetInvariantsScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerOffsetInvariantsScenarioTest.scala) | `globalSafeOffset` never regresses across eviction, rebalance, retry, and multi-TP interleaving |
| [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) | Full lifecycle with real `IndexManagerV2` + `InMemoryStorageInterface`: crash recovery, migration from V1, master-lock fallback, active-partition-key GC protection, HWM semantics |

### Stage 5b ? Partition-batch commit mode (`commit.mode=batch`)

Tests for the opt-in batch commit mode, in which every open writer on a Kafka topic-partition is
committed together through a single master-lock CAS and deduplication uses a topic-partition-level
floor. Each row names the invariant it protects: **[NL]** no data loss, **[ND]** no duplication,
**[Z]** no zombie regression, **[B]** baseline / behaviour pin.

| Test file | What is verified |
|---|---|
| [`BatchCommitScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/BatchCommitScenarioTest.scala) | End-to-end acceptance for the partial-commit + in-window-restart scenario, parameterised on `CommitMode`. **[B]** granular: a same-hour wall-clock key silently drops the re-delivered 100..199 (pins today's loss). **[B]** granular: a post-boundary restart re-writes the already-committed 200..250 (pins today's duplication). **[B]** granular: a deterministic key loses and duplicates nothing. **[NL]** batch: the same-hour wall-clock restart writes 100..199 exactly once and leaves exactly one object under `data/`. **[ND]** batch: after a durable batch commit a post-boundary restart with a brand-new key skips all 51 of 200..250 and writes 251. **[B]** batch: a deterministic key gives the same guarantee. The granular tests are the tripwire for granular behaviour being unchanged. |
| [`WriterStageTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterStageTest.scala) | The `Staged` write state and the `stage` / `finalizeCommit` pair. **[ND]** `stage` on `Writing` calls `complete()` once and produces exactly one object under `.temp-upload/<connector>/<topic>/<partition>/<batchUuid>/` whose eTag and path are recorded on the state, and the derived `CopyOperation` is built from those fields (`Staged` has no `deleteOp`: `mvFile` moves the object, so a separate temp delete would be dead code). **[ND]** `stage` on a writer already `Staged` for the same batch id performs no storage call and returns the identical state. **[ND]** `stage` on a writer `Staged` by a different batch re-uploads once under the new id, with bucket, final path, offsets, timestamps and record count unchanged, keeps the local file and the old temp, and balances the in-flight metric (LC-349). **[ND]** the re-stage keeps the frozen final path even when the namer would now answer differently. **[NL]** a failed re-upload is NonFatal, leaves the old `Staged` and counts one failed file; the next attempt re-stages again. **[NL]** a re-stage with the local file gone is Fatal and names the staging path. **[NL]** `stage` on `Uploading` re-uploads and keeps the local file. **[NL]** a transient upload failure is `NonFatal` with `rollBack == false`, the writer stays `Uploading`, nothing is under `.temp-upload/`, and the retry succeeds. **[NL]** a missing staging file is `Fatal` with `rollBack == true`, `topicPartitions == Set(tp)` and the staging path in the message. **[NL]** an IOException-caused `complete()` failure is Fatal, a non-IOException one stays NonFatal. **[B]** `stage` on `NoWriter` is `Right(None)` with no storage call. **[NL]** `finalizeCommit` moves to `NoWriter` at the batch offset, deletes the local file, counts the file/records/bytes, and is monotone. **[NL]** a `Staged` writer is an offset barrier, has a pending upload, is neither idle nor flushable; `close()` deletes the local file but leaves the temp object; `commit` on `Staged` is Fatal. |
| [`WriterManagerBatchFloorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerBatchFloorTest.scala) | The topic-partition dedup floor `max(masterW(tp), maxBuffered(tp))`. **[ND]** offsets at or below the master floor are skipped whichever key they route to, and the first offset above it is written. **[ND]** in-process re-delivery after a key rotation does not re-buffer offsets the task already holds (3 skipped, the failed offset written once under the new key, the original writer still buffering). **[ND]** an interleaved offset first seen under key A is skipped when re-delivered under key B. **[NL]** `cleanUp(tp)` resets the buffered component so rolled-back records are written again. **[NL]** `close()` does the same. **[B]** granular mode with the identical sequence still re-buffers, pinning that the floor is batch-only. |
| [`WriterCommitManagerBatchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerBatchTest.scala) | The `commitBatch` protocol against a real `IndexManagerV2`. **[NL]** two `Writing` writers commit both files, the master advances to the batch offset with no pending state, both writers finalise and no temps remain. **[ND]** the CAS payload carries exactly one `Copy` per staged writer, each pinned to that temp's eTag, with no `Upload` or `Delete` op. **[NL]** the CAS `committedOffset` is the master floor even when an idle sibling carries a stale one. **[NL]** a staging failure before the CAS is a non-rollback batch error and leaves the master lock byte-identical with nothing under `data/`. **[ND]** the retry after a staging failure re-stages every writer under one new batch id: both writers upload again, the copies point at the new temps with their eTags, the destinations are unchanged, and A's first temp is left as an orphan (LC-349). **[NL]** the retry commits both files with the exact bytes even when the sweep deleted A's temp between the attempts (LC-349 Bug A). **[NL]** a failed CAS is Fatal, changes nothing durable, and a restart replays from the old floor. **[NL]** a mid-chain copy failure is Fatal and the recorded remaining ops let a restart finish the batch with one object per final path. **[NL]** a last-Copy failure is Fatal (A7 ? was NonFatal); a restart (`IndexManagerV2.open`) resumes the chain with no new upload. **[NL]** a lock update that fails after a successful copy is Fatal with rollback; under NOOP the production error path throws `FatalConnectException` and drops every writer, and a restart completes from the persisted `PendingState` with no upload and A not rewritten (LC-349 AC3c). **[B]** an all-idle batch is a no-op with no CAS. **[ND]** a provider whose move leaves the source behind still returns `Right`; the leftover temp becomes sweep work (there is no post-commit delete in the batch chain), and the next owner's `open()` sweep (minimum age 0) reaps it. **[NL]** under NOOP a transient re-stage failure in `put()`'s `recommitPending` fails the task (`RetriableIntegrityException`) and the reported offset never passes the un-processed records; under RETRY it is still re-delivered as `RetriableException`. **[B]** all three batch-mode routing entry points commit the whole topic-partition, and granular mode still routes to `Writer.commit`. **[NL]** `[M'3]` a sweep started on another thread while the batch is staging (minimum age 0) leaves A's fresh temp alone; the commit completes first and the sweep finishes afterwards (LC-349 Bug B). (removed: duplicate of `WriterManagerPreCommitTest` at the wrong layer.) |
| [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) (batch additions) | **[NL]** batch `preCommit` returns the `Staged` writer's `firstBufferedOffset` rather than the idle sibling's committed offset. **[NL]** the barrier tracks null-skipped records correctly, returning the first buffered offset and only advancing past it once every writer is idle. **[B]** the `globalSafeOffset` monotonicity `require`s still hold across `cleanUp` and re-seed. |
| [`MasterLockFrequencyTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/MasterLockFrequencyTest.scala) (batch additions) | **[B]** batch `preCommit`, `cleanUp` and `close` never call `updateMasterLock` or `cleanUpObsoleteLocks`. **[B]** for writer state where granular mode performs a forced `Revoke` master-lock write, batch mode performs none ? the two arms are run side by side. |
| [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) (batch additions) | **[Z]** `open()` on an existing pending-free lock rewrites the owner field and eTag (seeded with a *different* owner than the opener, so the assertion is not vacuous) ? `committedOffset`/`pendingState` are unchanged, `getSeekedOffsetForTopicPartition` unchanged ? in both granular and batch modes. **[Z]** a task that opened earlier is fenced at the new owner's `open()`: its `update` and `updateMasterLock` return `Fatal` and storage holds the new owner's content. **[Z]** a bump CAS that loses one race re-reads and retries the same arm, succeeding on the second attempt. **[Z]** exhausting every retry attempt fails `open()` and clears the partition's cached seek state. **[B]** batch mode never starts the granular GC drain; the periodic `.temp-upload` sweep now follows `gc.sweep.enabled` in batch mode too, mirroring granular. |
| [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala) | Granular -> batch migration. **The dedup floor is master-only (see the design doc's [Dedup floor](datalake-exactly-once-partitionby.md#dedup-floor)); legacy locks are fenced and purged for zombie-safety only, decoupled from deduplication.** **[Z]** the first batch `open` eTag-bumps every legacy lock then purges them, leaving the `*.lock.tmp.*` orphan untouched. **[NL]** a legacy lock ahead of the master floor does NOT skip replayed records: they are re-written, never lost (the accepted migration duplicate window). **[NL]** a legacy pending Copy/Delete chain is resolved and purged at open; replay re-writes, not skips. **[NL]** a legacy pending chain whose upload never happened is dead-worker cleared and purged; replay re-writes. **[Z]** a bump that loses one race re-reads and retries, succeeding; exhausting the budget is non-fatal to `open()` and leaves that lock unfenced for this cycle only. **[B]** a legacy lock is purged immediately at `open()`, independent of any batch commit or watermark. **[NL]** a never-seen key's dedup floor is the master offset alone, with no per-key GET at all. **[B]** a purge that fails leaves the lock in place; the next `open()` retries and succeeds. **[B]** a legacy-lock LIST failure leaves the TP unresolved but `open()` still succeeds; retried on the next `open()`. **[B]** purge chunks deletes by `gcBatchSize`, purging every lock across multiple delete calls. The purge sends no more locks per delete call than the store sends in one request, whatever `gcBatchSize` is. **[B]** a purged TP does not consult a key that appears afterwards; the record is written, not skipped. **[Z]** bump-first: the new owner's open fences a granular zombie that opened earlier. **[NL]** zombie-first: the new owner resolves a chain the zombie already completed and purges it; replay re-writes (a duplicate object), never loses. **[ND]** a batch Copy chain whose source is already gone (dest present) resolves as idempotent success. **[NL]** a batch Copy chain whose source AND destination are both missing fails loudly, not silently. (other variants removed: the per-key legacy floor they exercised no longer exists.) |
| [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) (createWriter `max` fallback) | **[B]** the `createWriter` granular fallback with a lock at or above the master floor uses the granular offset (pin, green before the change). **[ND]** with a stale granular lock below the master floor the floor becomes the master offset ? red on `orElse`, green on `max` ? closing the duplication window when a lock is GC'd below the master. |
| [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala) (batch -> granular rollback) | **[ND]** batch -> granular rollback: a stale legacy lock below the committed master floor cannot re-write a committed record. **[NL]** rollback with a pending batch `[Copy, Copy]` chain: granular `open` completes both copies, clears the pending state, and skips `<= P`. (removed: it built only granular components and exercised no rollback path, duplicating `GranularLockScenarioTest`.) |
| [`BatchTempSweepTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchTempSweepTest.scala) | The batch-mode `.temp-upload` orphan sweep at `open()`. **[NL]** a temp referenced by a resolvable pending Copy is completed by open, not swept first. **[NL]** a temp referenced by a pending state open could not resolve is not deleted (open short-circuits before the sweep). **[B]** an aged unreferenced temp under the connector-scoped prefix is swept; a fresher one is kept. **[B]** temps under another connector's prefix or the granular layout are never touched. **[B]** a sweep LIST failure leaves `open()` successful. **[NL]** an unreadable master lock skips the sweep; the periodic sweep keeps a live batch's referenced temps, also when the master read fails. LC-349 M' (deterministic: latches, storage hooks, lock-queue observation): **[NL]** `[M'1]` a commit holding the partition lock makes the delete wait, then the sweep spares what the commit referenced. **[NL]** `[M'2]` a CAS between the LIST and the delete spares the referenced temp. **[B]** `[M'4]` with `gcBatchSize=1` the sweep releases the lock between chunks, so a commit that queued during the first chunk runs before the remaining chunks (chunk-granular interleaving; fairness is pinned in `BatchCommitLocksTest`). **[Z]** `[M'5]` a second instance with a different `lockUuid` deletes nothing after the owner's `open()` and logs `lock owned by another instance; batch temp sweep skipped`. **[Z]** a takeover that lands between the LIST and the first delete chunk is caught by the chunk's fresh master read: nothing is deleted and the sweeping instance is fenced. **[Z]** `[M'6]` a partition closed by `closePartitions`, or whose state was cleared, is not swept, before or mid-pass. `[M'6b]` a partition closed before the pass costs no master read and no LIST. **[NL]** `[M'7]` an unreadable master lock on the per-chunk fresh read stops the pass. **[B]** `[M'8a]`/`[M'8b]` an interrupt, or `close()`, while waiting on the lock issues no delete and restores the flag. `[M'8c]` after that interrupt the pass visits no further partition: no master read and no LIST for it. Owned-partitions set: **[Z]** `[S2b-1]`/`[S2b-2]` a closed partition is not swept by the `open()` or the periodic sweep, even while work is accepted for the partitions kept after a cooperative revoke, which the periodic sweep still sweeps. **[B]** `[S2b-3]` a brand-new partition with no committed offset is swept during its own `open()`. **[B]** `[S2b-4]` revoke then reassign makes it sweepable again. **[Z]** `[S2b-5]` only `closePartitions` removes a partition from the set; `open()` of another set does not. **[Z]** `[S2b-6]` `close()` clears the set, so a sweep running after close deletes nothing. **[B]** `[S2b-7]` a missing master lock on the fresh read still deletes the chunk. (**[B]** ?the connector-scoped vs granular temp-path shapes? lives in `WriterStageTest`.) |
| [`BatchCommitLocksTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchCommitLocksTest.scala) | The per-partition commit lock map (LC-349). **[Z]** the same lock instance is returned for a partition across a cooperative revoke (`closePartitions` of one partition, with a seeded committed offset) and reassign, and across a close of every partition and reopen. **[Z]** entries are never removed. **[B]** the lock is fair. **[B]** `withLock` holds the lock for the body and releases it, also on a throw. **[B]** `withLockInterruptibly` on an interrupted thread throws without running the body. **[B]** the no-op implementation runs the body. |
| [`S3BatchRestageAfterSweepTest`](../kafka-connect-aws-s3/src/it/scala/io/lenses/streamreactor/connect/aws/s3/sink/S3BatchRestageAfterSweepTest.scala) (S3 IT) | LC-349 end to end on S3Proxy, batch mode, `error.policy=RETRY`, sweep every 1 s with a 1 s minimum age, an IT-only fault seam on `uploadFile` and `mvFile`. A seed batch commits first, because the periodic sweep only visits partitions with a committed offset. **[NL]** Case 1 (line 230): B's stage upload fails, the sweep deletes A's unreferenced temp, and the retry re-stages and commits both files exactly once with the exact records; no temp remains, the master is at offset 4 with no `PendingState`, and `preCommit` returns 5. Red on unfixed code with `... both missing`. **[NL]** Case 2a (line 391): the retry's copy of A fails after the CAS; every persisted source survives two further sweep passes; a fresh task's `open()` finishes the batch, each file lands once, nothing is re-uploaded, and re-delivery adds no file. **[ND]** Case 2b (line 445): A lands, B's copy fails; on restart B lands, A keeps its eTag, and nothing is re-uploaded, also after re-delivery. |
| [`WriterManagerZombieIntegrationTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerZombieIntegrationTest.scala) (batch additions) | End-to-end batch zombie scenarios with two real `WriterManager`+`IndexManagerV2` pairs over shared storage. **[Z]** a pre-CAS batch zombie is fenced by the new owner's open; its `commitBatch` fails with nothing under `data/` and the owner replays each offset once. **[Z]** ping-pong: after a completed commit the fenced side surfaces Fatal and there is still exactly the one object Z committed before O opened, at Z's single agreed offset. **[Z]** batch->granular rollback: the granular owner's open fences the batch zombie and owns the master lock. (removed: Z commits fully *before* O ever opens, so this was plain restart re-delivery dedup, already pinned more strongly by `BatchCommitScenarioTest`'s equivalent scenario. removed: the ownership bump is mode-independent and already pinned at the `IndexManagerV2` level by the fencing tests. removed: identical shape to `BatchCommitScenarioTest` minus the wall-clock key rotation that makes it meaningful.) |
| [`CommitModeTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeTest.scala) | **[B]** `CommitMode.fromString` accepts `granular`/`batch` case-insensitively and rejects anything else with a message naming both valid values; the default mode is `Granular`. |
| [`IndexSettingsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/config/IndexSettingsTest.scala) | **[B]** an absent `connect.<prefix>.exactly.once.commit.mode` yields `Granular`; `batch` yields `Batch`; any other value is rejected by `ConfigDef` validation with a `ConfigException`. **[B]** `BATCH`/`Batch`/`batch` are all accepted at the `ConfigDef` level (`CaseInsensitiveValidString`), matching `CommitMode.fromString`'s case-insensitive parse. **[B]** `commit.mode=batch` with exactly-once disabled yields `indexOptions == None` (the setting has no effect; `IndexSettings.getIndexSettings` logs a WARN). |
| [`WriterManagerCreatorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/WriterManagerCreatorTest.scala) | **[B]** `IndexOptions.commitMode` is threaded into both the constructed `WriterManager` and the constructed `IndexManagerV2`, defaulting to `Granular`. |
| [`S3ConfigSettingsTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/config/S3ConfigSettingsTest.scala), [`GCPConfigSettingsTest`](../kafka-connect-gcp-storage/src/test/scala/io/lenses/streamreactor/connect/gcp/storage/config/GCPConfigSettingsTest.scala) | **[B]** each provider's sink `ConfigDef` gains exactly one key for the new commit mode and every key stays lower case. (ADLS has no equivalent key-count test; `DatalakeConfigSettingsTest` referenced here was removed as pointless in a later commit and never replaced.) |

### Stage 6 ? Sink-task orchestration (CloudSinkTask)

| Test file | What is verified |
|---|---|
| [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) | Live-commit `NonExistingFileError` ? `FatalConnectException` matrix across all three error policies (RETRY, NOOP, THROW ? lines 114?146); rollback chain clears `WriterManager` writer state (line 148); live-commit `Fatal` does NOT advance `preCommit` offset for either `IndexManagerV2` or `NoIndexManager` mode (lines 164, 174); mixed-batch partial failure ? rollback isolated to fatal TPs only (line 188); mid-chain `Copy` failure under `RETRY` throws `FatalConnectException`, NOT `RetriableException`, and the temp blob remains for crash-recovery replay (line 230); unswallowable `IndexManager` error matrix under all three policies ? `RetriableIntegrityException` wrapped under RETRY, rethrown as-is under NOOP/THROW (lines 262, 271, 278); `BatchCloudSinkError` batch matrix (fatal+unswallowable, only-unswallowable, only-swallowable ? lines 311, 336, 366); `recommitPending` across polls and empty-poll retry (lines 666, 693); each `Writer.commit` attempt generates a distinct `tempFileUuid` regression guard (line 730); `close(partitions)` calls `IndexManager.closePartitions` with exactly those partitions |
| [`ExceptionsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExceptionsTest.scala) | `BatchCloudSinkError` truth tables: `rollBack()` ? `fatal.nonEmpty`; `topicPartitions()` returns ONLY the fatal TPs; `hasUnswallowable` flips on at least one unswallowable non-fatal; `exception()` prefers a fatal cause and is deterministic across multi-fatal / multi-nonFatal batches (sort by `(topic, partition)` and by message) |

### Stage 7 ? Storage I/O per provider

| Test file | Provider | What is verified |
|---|---|---|
| [`AwsS3StorageInterfaceTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3StorageInterfaceTest.scala) | S3 | `mvFile` (success, 404 idempotence, both-missing fatal, KMS 400 permanent error); `deleteFiles` batch; `writeBlobToFile` conditional write |
| [`GCPStorageStorageInterfaceTest`](../kafka-connect-gcp-storage/src/test/scala/io/lenses/streamreactor/connect/gcp/storage/GCPStorageStorageInterfaceTest.scala) | GCS | Storage interface unit tests against mock GCS SDK |
| [`DatalakeStorageInterfaceTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/storage/DatalakeStorageInterfaceTest.scala) | Azure ADLS | `mvFile` source-absent + dest-present idempotence; 403/409 non-masking; `createFileWithResponse` conditional write (If-Match eTag) |
| [`InMemoryStorageInterfaceTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/testing/InMemoryStorageInterfaceTest.scala) | In-memory | Contract tests for the test double used by unit tests; `NoOverwriteExistingObject` CAS semantics; key-length non-enforcement documentation |

---

## Cross-cutting matrices

The matrices below are organised by topic rather than by pipeline stage because the behaviour they
pin is orthogonal to the commit chain: GC robustness, provider-level error narrowing, configuration
collisions, and storage-layer determinism hazards.

### Sweep / GC robustness

| Scenario | Test file |
|---|---|
| `drainGcQueue` re-enqueues on `Left(err)` and drains on subsequent `Right` | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| `drainGcQueue` catches `InterruptedException`, restores the interrupt flag, and re-enqueues unprocessed items | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| `cleanUpObsoleteLocks` returns `Left` when `bucketAndPrefixFn` fails for non-empty `keysToRemove` | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| `sweepOrphanedLocks` skips partition when `bucketAndPrefixFn` returns `Left` | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Concurrent CAS race on sweep marker: only one of two instances wins | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Shuffle fairness: all 4 partitions swept eventually with `gcSweepMaxReads=1` | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Sweep does NOT enqueue locks with no `committedOffset` but active `PendingState` (the test uses a legacy `[Delete]` lock) | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| `sweepOrphanedLocks` ignores sweep-marker files; does not treat them as granular locks | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Construction rejects `gcSweepMinAgeSeconds < gcSweepIntervalSeconds` with `IllegalArgumentException` | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Batch `.temp-upload` sweep at `open()`: aged unreferenced temp deleted, fresh one kept ; other-connector/granular-layout temps untouched ; a resolvable pending Copy is completed not swept ; an unresolvable one is not deleted ; a LIST failure leaves `open()` `Right`  | [`BatchTempSweepTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchTempSweepTest.scala) |
| Batch `.temp-upload` sweep deletes are serialised with commits (per-partition lock per delete chunk, fresh master read, owner fence, owned-partitions check, interrupt-safe) | [`BatchTempSweepTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchTempSweepTest.scala) `[M'1]`-`[M'8c]`, `[S2b-1]`-`[S2b-7]`; [`WriterCommitManagerBatchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerBatchTest.scala) `[M'3]`; [`BatchCommitLocksTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchCommitLocksTest.scala) |
| Batch mode starts neither the GC drain nor the granular-lock sweep executor; granular starts both  | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |

### Mode switching (`commit.mode`)

| Scenario | Test file |
|---|---|
| granular ? batch: `open()` eTag-bumps every legacy lock , resolves pending chains (), and purges every lock immediately once fenced (/) -- deduplication is master-only throughout and never consults these locks (/pin the resulting accepted-duplicate, never-lost behaviour), fences granular zombies  | [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala) |
| batch ? granular (rollback): a stale legacy lock cannot re-write a committed record , a pending `[Copy,Copy]` chain is completed by granular `open` ; the `createWriter` `max` hardening () | [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala), [`GranularLockScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/GranularLockScenarioTest.scala) |

### Provider semantics ? non-masking and idempotence

| Scenario | Provider | Test file |
|---|---|---|
| 404 idempotence: `mvFile` source absent + dest present ? `Right` | S3 | [`AwsS3StorageInterfaceTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3StorageInterfaceTest.scala) |
| Both-missing 404 ? `Left(FileMoveError)` with `IllegalStateException`; not treated as idempotent success | S3 | [`AwsS3StorageInterfaceTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3StorageInterfaceTest.scala) |
| Permanent KMS 400 error ? `Left(FileMoveError)`; not treated as idempotent success; delete not called | S3 | [`AwsS3StorageInterfaceTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3StorageInterfaceTest.scala) |
| 403 Forbidden ? `Left(FileMoveError)` (not masked as success) | Azure ADLS | [`DatalakeStorageInterfaceTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/storage/DatalakeStorageInterfaceTest.scala) |
| 409 Conflict ? `Left(FileMoveError)` (not masked as success) | Azure ADLS | [`DatalakeStorageInterfaceTest`](../kafka-connect-azure-datalake/src/test/scala/io/lenses/streamreactor/connect/datalake/storage/DatalakeStorageInterfaceTest.scala) |
| Tombstone record written in bytes format (parity with S3) | GCS | [`CoreSinkTaskTestCases`](../kafka-connect-gcp-storage/src/it/scala/io/lenses/streamreactor/connect/cloud/common/sink/CoreSinkTaskTestCases.scala) (IT) |
| Tombstone record written in bytes format | S3 | [`CoreSinkTaskTestCases`](../kafka-connect-aws-s3/src/it/scala/io/lenses/streamreactor/connect/cloud/common/sink/CoreSinkTaskTestCases.scala) (IT) |

### Connector / configuration collisions

| Scenario | Test file |
|---|---|
| Same `indexes-dir`, different topics ? independent index trees (no collision) | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Same topic, different `connectorName` ? independent index trees (no collision) | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |
| Same connector + topic + `indexes-dir` ? competing `updateMasterLock` produces eTag mismatch | [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala) |

### Storage limits and determinism hazards

| Scenario | Test file |
|---|---|
| Over-long PARTITIONBY paths: the connector does not pre-validate; the SDK rejects (S3/GCS-flat: 1024-byte UTF-8; ADLS Gen2: 1024-character; GCS-HNS: 512+512 split) and the resulting `UploadError` is mapped to `FatalCloudSinkError` by `ensureGranularLock` / `updateForPartitionKey`. No data is written. | n/a ? provider-side rejection |
| `InMemoryStorageInterface` does not enforce a key-length limit; tests using the in-memory double can pass keys longer than real providers would accept | n/a ? operator contract |
| SMT non-determinism: in the default granular mode the contract requires a deterministic `PARTITIONBY` derived from record value/key fields; a wall-clock/random SMT can cause silent data loss on replay. The supported fix is `commit.mode=batch`, which deduplicates against a topic-partition floor. Pinned by [`BatchCommitScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/BatchCommitScenarioTest.scala) vs ? see [`docs/datalake-exactly-once-partitionby.md`](./datalake-exactly-once-partitionby.md) ?"Failure mode: silent data loss" | granular: operator contract; batch: covered |
| Each `Writer.commit` attempt produces a distinct `tempFileUuid` (regression guard) | [`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala) |

### Error-policy classification matrix

The matrix below shows how `CloudSinkTask.handleErrors` and the active `ErrorPolicy` translate
each error class into a thrown exception. The corresponding tests live in
[`CloudSinkTaskTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/CloudSinkTaskTest.scala)
(lines 114?393) and [`ExceptionsTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/ExceptionsTest.scala).

| Error class | RETRY | NOOP | THROW | `cleanUp(tp)` invoked? |
|---|---|---|---|---|
| `FatalCloudSinkError` (e.g. live-commit `NonExistingFileError`, mid-chain `Copy` failure) | `FatalConnectException` rethrown as-is ? NOT wrapped in `RetriableException` | `FatalConnectException` rethrown as-is ? NOT silently swallowed | `FatalConnectException` rethrown as-is | yes ? scoped to the fatal TPs only |
| `BatchCloudSinkError` with `fatal.nonEmpty` (mixed batch with at least one fatal) | `FatalConnectException` (fatal precedence; no `RetriableIntegrityException` leaked) | `FatalConnectException` | `FatalConnectException` | yes ? only for fatal TPs; non-fatal sibling TPs survive |
| `NonFatalCloudSinkError(swallowable=false)` / `BatchCloudSinkError` with only unswallowable non-fatals (e.g. transient granular-lock read timeout) | wraps in `RetriableException(cause=RetriableIntegrityException)` ? Connect re-delivers the same batch | `RetriableIntegrityException` rethrown as-is ? fail-fast, no silent skip | `RetriableIntegrityException` rethrown as-is ? fail-fast | no |
| `NonFatalCloudSinkError(swallowable=true)` / `BatchCloudSinkError` with only swallowable non-fatals (e.g. transient `UploadFailedError`) | wraps in `RetriableException(cause=ConnectException)` (NOT `Fatal`) | logged at WARN and swallowed; `put` returns normally | `ConnectException` rethrown as-is ? task fails | no |

**`commit.mode=batch` rows.** `commitBatch` produces the same error classes, aggregated per topic-partition into a `BatchCloudSinkError` (flattened, never nested): a `stage()` transient upload is a swallowable/unswallowable `NonFatal` (`rollBack=false`; retried by `recommitPending`, which re-stages every writer under a new batch id), while a `stage()` missing-file, a CAS failure, any `Copy` failure (mid-chain or last) and a lock update after a copy are `Fatal` (`rollBack=true`; restart replays from the master floor). These follow the same RETRY/NOOP/THROW columns above. Pinned by [`WriterCommitManagerBatchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerBatchTest.scala) .

---

## Unit vs integration split

**Unit tests** use `InMemoryStorageInterface` from `kafka-connect-cloud-common` as the storage backend.
They run on every `sbt test` without any container infrastructure and cover the full sink-pipeline logic in isolation.
All tests in `kafka-connect-cloud-common/src/test` and the provider-specific `src/test` directories fall into this category.

**Integration tests** (`src/it`) run against a real cloud-provider emulator container spun up by Testcontainers:

| Provider | Container image | Entry-point |
|---|---|---|
| S3 | LocalStack (via `S3ProxyContainerTest`) | `S3SinkTaskTest`, `CoreSinkTaskTestCases` |
| GCS | `fake-gcs-server` (via `GCPProxyContainerTest`) | `GCPStorageSinkTaskTest`, `CoreSinkTaskTestCases` |
| Azure ADLS | Azurite (via `AzuriteContainerTest`) | `AzureDatalakeSinkTaskTest`, `AzureDatalakeReplayScenariosTest` |

The shared `CloudPlatformEmulatorSuite` trait wires container lifecycle and provides a `storageInterface` instance backed by the real SDK.
`CoreSinkTaskTestCases` is copied (not shared via a common module) into each provider's IT tree so each runs against its own emulator.

### Real-cloud conditional-delete checks

The conditional-delete contract (`deleteFilesIfMatch`, `deleteFile`, `conditionalDeleteMaxObjects`) and the granular commit chain can be checked against real AWS S3, GCS and ADLS Gen2 with one sbt command per cloud. The target and the credentials are ScalaTest config-map arguments, passed after `--` on the `testOnly` command as `-D<name>=<value>`:

- Without arguments (and without the fallback env vars below), CI and a plain `sbt it:test` never touch a cloud account. No cloud client is built.
  - [`ConditionalDeleteIT`](../kafka-connect-aws-s3/src/it/scala/io/lenses/streamreactor/connect/aws/s3/storage/ConditionalDeleteIT.scala) (S3) runs on the Floci emulator, and its real-cloud-only cases report as canceled.
  - The GCS and ADLS `ConditionalDeleteRealCloudIT` suites report every test as canceled.
- With arguments, the run uses an existing bucket or filesystem and never creates or deletes one.
  - Every object goes under a per-run `conditional-delete-it/<uuid>/` prefix.
  - `afterAll` removes what is left under that prefix. If the cleanup fails, it logs a warning and the suite still passes.
- Arguments that are given but unusable abort the suite with a message naming the argument: for example a key file that does not exist, a cloud argument without the bucket or filesystem, or two credential options at once.
- The clients are built by the connector's own client creators (`AwsS3ClientCreator`, `GCPStorageClientCreator`, `DatalakeClientCreator`) and auth modes, so the arguments mirror the connector's auth options.
- Logs name only the bucket or filesystem, the project, account, region and endpoint, the auth mode and the key file path. No secret is logged. When building a client fails with a secret-bearing option (inline JSON, a key file, static keys, an account key or a connection string), the error reports only the exception types, since a parser may quote the credential.

Arguments per cloud:

| Cloud | Argument | Connector equivalent | Notes |
|---|---|---|---|
| AWS S3 | `s3.bucket` | | Switches the suite from Floci to S3. Required for the real-cloud cases. |
| | `s3.versioned.bucket` | | Optional: a bucket with versioning enabled, for the versioned cases. |
| | `s3.region` | `connect.s3.aws.region` | Optional. Otherwise `AWS_REGION` or the SDK default. |
| | `s3.access.key` + `s3.secret.key` | `connect.s3.aws.auth.mode=Credentials` with `connect.s3.aws.access.key` and `connect.s3.aws.secret.key` | Optional; both or neither. Neither: `connect.s3.aws.auth.mode=Default`, the default AWS credential chain. |
| | `s3.endpoint`, `s3.path.style` | `connect.s3.custom.endpoint`, `connect.s3.path.style.access` | Optional, for another S3 endpoint. `s3.path.style` is `true` or `false`. |
| GCS | `gcs.bucket` | | Required. |
| | `gcs.credentials.file` | `connect.gcpstorage.gcp.auth.mode=File` with `connect.gcpstorage.gcp.file` | A service-account key file (the JSON with `project_id`, `client_email`, `private_key`, ...). |
| | `gcs.credentials.json` | `connect.gcpstorage.gcp.auth.mode=Credentials` with `connect.gcpstorage.gcp.credentials` | The key file's JSON inline. Set it through `CONDITIONAL_DELETE_IT_GCS_CREDENTIALS_JSON`; a real key cannot be quoted safely as a `-D` argument (see the commands below). At most one of the two. Neither: `Default`, Application Default Credentials. |
| | `gcs.project.id` | `connect.gcpstorage.gcp.project.id` | Optional. Otherwise the key file's `project_id`, `GOOGLE_CLOUD_PROJECT` or the ADC project. |
| | `gcs.host` | `connect.gcpstorage.endpoint` | Optional host override. |
| ADLS Gen2 | `adls.filesystem` | | Required. |
| | `adls.connection.string` | `connect.datalake.azure.auth.mode=ConnectionString` with `connect.datalake.azure.connection.string` | |
| | `adls.account` + `adls.account.key` | `connect.datalake.azure.auth.mode=Credentials` with `connect.datalake.azure.account.name` and `connect.datalake.azure.account.key` | Shared key. |
| | `adls.account` alone | `connect.datalake.azure.auth.mode=Default` | `DefaultAzureCredential`. |
| | `adls.endpoint` | `connect.datalake.endpoint` | Optional, for the account modes. Otherwise `https://<account>.dfs.core.windows.net`. |

Options the connectors do not have are not offered. S3 has no session-token or profile option, and ADLS has no service-principal option. The default chains cover them: `AWS_PROFILE`, or `AWS_SESSION_TOKEN` next to `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, with no `s3.access.key`; and `AZURE_TENANT_ID`, `AZURE_CLIENT_ID` and `AZURE_CLIENT_SECRET` with `adls.account` alone, which `DefaultAzureCredential` reads.

Permissions needed:

| Cloud | Permissions |
|---|---|
| AWS S3 | `s3:PutObject`, `s3:GetObject`, `s3:ListBucket`, `s3:DeleteObject`; on the versioned bucket also `s3:ListBucketVersions` and `s3:DeleteObjectVersion`, which only the cleanup uses |
| GCS | `storage.objects.create`, `storage.objects.get`, `storage.objects.list`, `storage.objects.delete` on the bucket. `roles/storage.objectAdmin` covers them. |
| ADLS Gen2 | a hierarchical-namespace account. With `DefaultAzureCredential`, `Storage Blob Data Contributor` on the filesystem (create, read, list and delete paths). A connection string or an account key carries full account access. |

Commands, one per auth option:

```bash
# AWS S3, default credential chain
sbt "aws-s3/IntegrationTest/testOnly *ConditionalDeleteIT -- -Ds3.bucket=my-test-bucket -Ds3.versioned.bucket=my-versioned-test-bucket -Ds3.region=eu-west-1"

# AWS S3, static keys
sbt "aws-s3/IntegrationTest/testOnly *ConditionalDeleteIT -- -Ds3.bucket=my-test-bucket -Ds3.versioned.bucket=my-versioned-test-bucket -Ds3.region=eu-west-1 -Ds3.access.key=<access key id> -Ds3.secret.key=<secret key>"

# GCS, service-account key file
sbt "gcp-storage/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dgcs.bucket=my-test-bucket -Dgcs.credentials.file=/path/to/key.json"

# GCS, inline key JSON. Pass it through the env var, not as a -D argument: a key's own double quotes
# end sbt's quoted token, and sbt turns the `\n` escapes in `private_key` into real newlines.
CONDITIONAL_DELETE_IT_GCS_CREDENTIALS_JSON="$(cat /path/to/key.json)" \
  sbt "gcp-storage/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dgcs.bucket=my-test-bucket"

# GCS, Application Default Credentials (e.g. after `gcloud auth application-default login`)
sbt "gcp-storage/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dgcs.bucket=my-test-bucket -Dgcs.project.id=my-project"

# ADLS, connection string. It contains `;`, which sbt reads as a command separator unless
# the argument is double-quoted inside the single-quoted sbt command.
sbt 'azure-datalake/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dadls.filesystem=my-test-filesystem "-Dadls.connection.string=<connection string>"'

# ADLS, account key
sbt "azure-datalake/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dadls.filesystem=my-test-filesystem -Dadls.account=mytestaccount -Dadls.account.key=<account key>"

# ADLS, DefaultAzureCredential (e.g. after `az login`)
sbt "azure-datalake/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dadls.filesystem=my-test-filesystem -Dadls.account=mytestaccount"
```

Values passed with `-D` end up in the shell history and, while sbt runs, in the process list (`ps`). For GCS prefer `gcs.credentials.file`, which puts only a path on the command line. For the other secrets, use the env-var fallback:

- Each argument falls back to an env var named `CONDITIONAL_DELETE_IT_` plus the argument in upper case with `.` replaced by `_`: `s3.secret.key` falls back to `CONDITIONAL_DELETE_IT_S3_SECRET_KEY`, `adls.connection.string` to `CONDITIONAL_DELETE_IT_ADLS_CONNECTION_STRING`, `gcs.bucket` to `CONDITIONAL_DELETE_IT_GCS_BUCKET`, and so on. `s3.region` also falls back to `AWS_REGION`, and `gcs.project.id` to `GOOGLE_CLOUD_PROJECT`.
- An argument wins over its env var. The credentials are taken as a group: when any credential argument is given (`s3.access.key`/`s3.secret.key`; `gcs.credentials.file`/`gcs.credentials.json`; `adls.connection.string`/`adls.account`/`adls.account.key`), only the arguments are used for them; otherwise only the env vars.
- The tests are not forked, so they read the env vars of the sbt JVM. Run them from a fresh `sbt`, not from an sbt server started earlier.

```bash
# e.g. ADLS with the connection string in the environment instead of on the command line
CONDITIONAL_DELETE_IT_ADLS_CONNECTION_STRING='<connection string>' \
  sbt "azure-datalake/IntegrationTest/testOnly *ConditionalDeleteRealCloudIT -- -Dadls.filesystem=my-test-filesystem"
```

What they assert:

- **S3**, with batch delete off (`DeleteObject` + `If-Match`) and on (`DeleteObjects` with a per-object `ETag`):
  - a match is `Deleted`, a stale ETag is `PreconditionFailed` and the object is kept, a missing key is `NotFound`. With batch delete on, the three go out as one `DeleteObjects` request and `conditionalDeleteMaxObjects` is 1000 (1 with it off); on AWS S3 its outcomes are printed before the assertion;
  - `deleteFile` deletes by path whatever the token, and a missing object is success;
  - an unconditional `deleteFiles` batch with a missing key succeeds.

  Real-AWS-only cases, on the versioned bucket, in both modes:
  - a match is `Deleted` and the key then reads as missing (a delete marker);
  - a stale ETag is refused and the object is kept;
  - `deleteFile` still deletes;
  - a missing key under `If-Match` is `NotFound`.
- **GCS** (`generationMatch`):
  - in one call over several objects, each gets its own outcome, in order: a match is `Deleted`, a stale generation is `PreconditionFailed` and the object is kept, a missing object is `NotFound`;
  - the generation `writeBlobToFile` returns equals the read one and is accepted by the delete;
  - `deleteFile` at the current generation deletes it;
  - `deleteFile` at a stale generation returns `Left` caused by `DeletePreconditionFailedException`.
- **ADLS** (`If-Match` path delete):
  - the GCS cases, plus:
    - a missing path under `If-Match` is `NotFound`, both for a path never written and for one deleted after its eTag was read;
    - the eTags from `writeBlobToFile` and from a read are both accepted by the delete. Whether the two are equal is printed, not asserted.
- **The granular commit chain**, on all three (on S3 with batch delete off, on Floci too): `PendingOperationsProcessors.processPendingOperations` runs the chain `Writer.commit` builds, `[Upload(local file -> <prefix>/.temp-upload/<uuid>), Copy(temp -> final, "placeholder")]`, with `escalateOnCancel = true` and a recording index update, against the real storage interface:
  - the call returns `Right` with the pending offset;
  - the temp object exists after the upload; afterwards the final object holds the local file's exact content and the temp is gone;
  - there are exactly two index updates: after the upload `[Copy]` at the committed offset, carrying the upload's token, then one that clears the pending state and commits the pending offset;
  - the token carried into the copy is the one the upload returned (the ETag on S3, the generation on GCS, the eTag on ADLS). It is printed.

  On all three, `mvFile` moves the object, so the copy alone removes the temp, and there is no Delete step. The tests are `ConditionalDeleteIT` "S3: the commit chain uploads to a temp key and copies it to the final key; the move removes the temp" and, in each `ConditionalDeleteRealCloudIT`, "GCS: the commit chain uploads to a temp path and copies it to the final path; the move removes the temp" and "ADLS: the commit chain uploads to a temp path and copies it to the final path; the move removes the temp".
- **A legacy chain**, on all three: a lock written by an older version, `[Upload, Copy, Delete]`, still resolves. The tests are "S3: a legacy [Upload, Copy, Delete] chain still resolves", "GCS: a legacy [Upload, Copy, Delete] chain still resolves" and "ADLS: a legacy [Upload, Copy, Delete] chain still resolves". The index updates are `[Copy, Delete]`, then `[Delete]`, then the commit. The Delete finds the temp already gone and the chain still completes. On S3 the delete is by path and sends no `If-Match`; [`AwsS3ConditionalDeleteTest`](../kafka-connect-aws-s3/src/test/scala/io/lenses/streamreactor/connect/aws/s3/storage/AwsS3ConditionalDeleteTest.scala) "deleteFile deletes by path and sends no If-Match" checks that on the request.
- **GCS `mvFile` against real preconditions** (fake-gcs-server ignores the source and target preconditions on a rewrite, so these run in `ConditionalDeleteRealCloudIT` only): "GCS: mvFile with the upload's generation moves the object", "GCS: mvFile settles a replay where the destination already exists", "GCS: mvFile with a stale source generation copies the current source and returns Right" (GCS refuses the fast copy, the lookups log the generation `WARN` and move the current source; the test fails if the source precondition is dropped) and "GCS: mvFile returns FileMoveError when source and destination are both missing". The request shape, the 404/412 fallback from `copy()` and from `getResult()`, and a delete failure that never falls back are unit-tested in [`GCPStorageStorageInterfaceTest`](../kafka-connect-gcp-storage/src/test/scala/io/lenses/streamreactor/connect/gcp/storage/GCPStorageStorageInterfaceTest.scala).
- **A take-over mid-batch on GCS**, with real conditional lock writes: "GCS: a takeover mid-batch replays through the move and fences the old task". Owner A records a two-file batch and moves one file; owner B bumps ownership and replays the batch; A resumes with its old token. Each final object exists once with the uploaded bytes, both temps are gone, the lock is B's, and A's lock write is refused (412) without changing it. The unit-level counterpart is "return Right when a stale copy races a recovery that already moved the object".

---

## How to extend this doc

When you add a sink test:

1. Identify which pipeline stage it primarily exercises (Stages 1?7 of **Default-path coverage**, or one of Stages A?H in the **Pipeline failure mosaic** if it pins a specific failure shape).
2. Add a row to the appropriate table in **Default-path coverage**, **Pipeline failure mosaic**, or **Cross-cutting matrices**.
3. If the test documents a known gap or intentional non-ideal behaviour, add a row to **What we explicitly do not test** with a one-liner explanation. If the new test closes one of the existing gap rows (e.g. Stage E or Stage G), remove that gap row and move the test into the corresponding mosaic row, flipping the verdict to `covered`.
4. If you add a new IT scenario for a specific provider, update the **Provider parity** row for that scenario.
5. If the new test directly answers one of the customer-facing questions (could a record be lost? could a record be duplicated?), add or update a row in the headline **Failure scenarios and customer outcomes** table at the top of this document with plain-English language.

Each mosaic row has four columns: `Failure shape`, `Recovery path`, `Test(s)`, `Verdict`. Keep table rows to one line where possible. Link to the test file using a repo-relative path and cite the line number for individual `test("?")` blocks so reviewers can locate them quickly.
