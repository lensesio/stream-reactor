# Datalake Exactly-Once Delivery with Custom Partitioning (PARTITIONBY)

This document explains how the datalake sink connectors (Amazon S3, Google Cloud Storage, Azure Data Lake Storage) achieve exactly-once delivery semantics when records are repartitioned into cloud storage using the `PARTITIONBY` clause, and the architectural issues that existed before the two-tier lock system was introduced.

For the end-to-end record-write pipeline (staging file lifecycle, two-step Upload → Copy chain, retry semantics, and error matrix), see [datalake-sinks-write-pipeline.md](datalake-sinks-write-pipeline.md).

For a map of which tests exercise each stage of this pipeline (default path and edge cases), see [datalake-sink-test-coverage.md](datalake-sink-test-coverage.md).

---

## Background: How Offset Tracking Works

Kafka Connect sink connectors consume records from Kafka topic partitions. To provide exactly-once guarantees, the connector must track which offsets have been durably written to cloud storage so that:

1. **On crash recovery**, it knows where to resume without re-writing records that are already in storage (avoiding duplicates).
2. **During normal operation**, it tells Kafka Connect which offsets are safe to commit to the consumer group, so that records are never skipped (avoiding data loss).

The connector uses **lock files** stored in cloud storage (e.g., `.indexes/<connector>/.locks/<topic>/<partition>.lock`) to persist this tracking state. The `.indexes` directory name is configurable via the `connect.<prefix>.indexes.name` connector property (default: `.indexes`). Each lock file is a small JSON document containing:

- `owner` -- a random UUID generated each time the task starts. Used purely for observability (inspecting who last wrote the lock); not used for any decision-making logic.
- `committedOffset` -- the highest Kafka offset whose record has been durably written to storage.
- `pendingState` -- (optional) in-flight operations that need to be completed or rolled back on restart.

Lock files are written atomically using **eTag-based conditional writes** (sometimes called "generation" or "precondition" writes). A write either fully succeeds with a new eTag, or fully fails leaving the previous value intact. There is no partial or corrupted state.

---

## What PARTITIONBY Does

Without `PARTITIONBY`, there is a one-to-one mapping between a Kafka partition and a `Writer` instance. A single writer handles all records from its partition, writes them sequentially to a single output file, and updates a single lock file.

With `PARTITIONBY`, the connector repartitions records based on field values in the record. For example:

```sql
INSERT INTO s3bucket:output SELECT * FROM my_topic PARTITIONBY _value.date
```

This fans out a single Kafka partition into **multiple output paths** (one per unique value of `date`). Each unique partition value gets its own `Writer`:

```
Kafka Partition 0
  ├─ Writer A (date=2024-01-01) → output/date=2024-01-01/000000000104.parquet
  ├─ Writer B (date=2024-01-02) → output/date=2024-01-02/000000000103.parquet
  └─ Writer C (date=2024-01-03) → output/date=2024-01-03/000000000099.parquet
```

Each writer accumulates records until a flush threshold is met (record count, file size, or time interval), then commits its batch to cloud storage and updates the lock file.

---

## The Problem: Single Lock File per Kafka Partition

### Architecture before the fix

Before the two-tier lock system, there was **one lock file per Kafka partition** regardless of how many writers existed:

```
.indexes/<connector>/.locks/<topic>/0.lock    ← shared by ALL writers for partition 0
```

Every writer for that Kafka partition called `indexManager.update` on the **same** lock file. The lock file stored a single `committedOffset`. Since writers handle disjoint, interleaved subsets of offsets, they **overwrote each other's progress**.

### Issue 1: Data Duplication

Consider Kafka partition 0 with two writers, each handling different date values. The offsets are interleaved across the partition because records arrive in Kafka order, not partitioned by date:

```
Offset 100  →  date=2024-01-01  →  Writer A
Offset 101  →  date=2024-01-02  →  Writer B
Offset 102  →  date=2024-01-01  →  Writer A
Offset 103  →  date=2024-01-02  →  Writer B
Offset 104  →  date=2024-01-01  →  Writer A
```

Writer A processes offsets {100, 102, 104} and commits first. The lock file is updated:

```json
{ "committedOffset": 104 }
```

Writer B processes offsets {101, 103} and commits **after** Writer A. The lock file is overwritten:

```json
{ "committedOffset": 103 }
```

The lock file now says 103, but Writer A already durably wrote records up to 104. If the process crashes and restarts:

1. The lock file is read → seek to offset 103.
2. Offset 104 is replayed. Writer A already wrote this record.
3. **Result: offset 104 is duplicated in the output.**

The root cause is that Writer B's lower committed offset **regressed** the lock file, erasing Writer A's higher progress. The commit order between writers is non-deterministic (depends on which writer's flush threshold is reached first), so this race is inherent to the single-lock design.

### Issue 2: Data Loss

Consider the reverse timing with a slightly different offset distribution:

```
Offset 100  →  date=2024-01-01  →  Writer A  (buffered, not yet committed)
Offset 101  →  date=2024-01-02  →  Writer B
Offset 102  →  date=2024-01-01  →  Writer A  (buffered, not yet committed)
Offset 103  →  date=2024-01-02  →  Writer B
Offset 104  →  date=2024-01-01  →  Writer A  (buffered, not yet committed)
Offset 105  →  date=2024-01-02  →  Writer B
```

Writer B reaches its flush threshold first and commits offsets {101, 103, 105}. Lock file: `committedOffset = 105`.

Writer A has offsets {100, 102, 104} **buffered in memory** but has not yet reached its flush threshold.

When Kafka Connect calls `preCommit`, the old code computed the offset to report as `max(committedOffset across all writers) + 1`. It found Writer B's committed offset 105 and returned **106** to Kafka Connect. Kafka committed consumer offset 106 to the consumer group.

Now the process crashes before Writer A commits:

1. On restart, Kafka seeks to offset 106 (the committed consumer offset).
2. Offsets 100, 102, 104 (Writer A's buffered data) are **never replayed** -- Kafka believes they were already processed.
3. **Result: offsets 100, 102, 104 are permanently lost.**

The root cause is that `preCommit` reported the **maximum** committed offset across writers, but other writers had uncommitted data at **lower** offsets. Kafka advanced past those offsets, and the buffered data was never delivered again -- whether the task stopped due to a crash (buffered data vanishes with the process) or a graceful rebalance (`close()` discards staging files). The damage is done the moment Kafka Connect commits the too-high consumer offset; how the task subsequently stops is irrelevant.

---

## The Solution: Two-Tier Lock Architecture

The fix introduces a **two-tier lock system** consisting of a master lock and per-writer granular locks.

### Lock file layout

```
<indexes-dir>/<connector>/.locks/<topic>/
  ├─ 0.lock                              ← Master lock (one per Kafka partition)
  └─ 0/                                  ← Granular lock directory
      ├─ date%3D2024-01-01.lock          ← Granular lock for Writer A
      ├─ date%3D2024-01-02.lock          ← Granular lock for Writer B
      └─ date%3D2024-01-03.lock          ← Granular lock for Writer C
```

Where `<indexes-dir>` is the value of `connect.<prefix>.indexes.name` (default: `.indexes`).

- **Master lock** (`<partition>.lock`): A single lock file per Kafka partition that stores the `globalSafeOffset`. This is what the consumer offset commit is based on, and what old code reads for backward compatibility.
- **Granular locks** (`<partition>/<partitionKey>.lock`): One lock file per writer, identified by a sanitized, deterministic partition key derived from the `PARTITIONBY` field values. Each writer tracks its own `committedOffset` independently.

Partition keys are derived by sorting field names alphabetically and URL-encoding both the field name and value to avoid path collisions. Fields and values are joined with a literal `=` separator, and multiple fields are separated by `_`:

```
PARTITIONBY _value.date, _value.hour
→ partitionKey = "date=2024-01-01_hour=12"
```

The structural `=` between field name and value is a literal character. URL encoding applies to the field name and value independently, so any `=` appearing *within* a data value is encoded as `%3D` (e.g., a value of `a=b` becomes `a%3Db`). Underscores are encoded as `%5F` because `_` is used as the separator between field-value pairs — without this encoding, distinct partition value combinations containing underscores could produce identical keys (e.g., fields `{"a" → "x_y", "z" → "1"}` and `{"a" → "x", "y_z" → "1"}` would both produce `a=x_y_z=1`). Simple alphanumeric values and hyphens (excluding underscores) pass through unencoded.

### How duplication is prevented

Each writer writes to its **own granular lock file**. Writers never overwrite each other's progress. Returning to the earlier example:

- Writer A commits offsets {100, 102, 104} → writes `committedOffset = 104` to `0/date%3D2024-01-01.lock`
- Writer B commits offsets {101, 103} → writes `committedOffset = 103` to `0/date%3D2024-01-02.lock`

On restart, each writer's `shouldSkip` method consults **its own granular lock**, so already-committed records are correctly identified and skipped regardless of commit order. Writer A's progress is never overwritten by Writer B.

### How data loss is prevented

The `preCommit` method now tracks the **first buffered (uncommitted) offset** of each writer. When computing the offset to report to Kafka Connect, it uses:

```
globalSafeOffset = min(firstBufferedOffset across all writers with uncommitted data)
```

This ensures Kafka **never advances past the lowest offset that might not be safely in storage**. Returning to the data loss scenario:

- Writer B committed to 105. Writer A has buffered data starting at offset 100.
- `globalSafeOffset = min(100, 106) = 100`
- Kafka Connect commits consumer offset **100**, not 106.

If the process now crashes, Kafka seeks back to offset 100. All of Writer A's data is re-delivered. Granular locks ensure Writer B's already-committed records (101, 103, 105) are correctly skipped via `shouldSkip`.

When **no** writer has uncommitted data (all writers are in `NoWriter` state after committing), `globalSafeOffset` is defined as `max(committedOffset across all writers) + 1`. This is the happy path: Kafka is told it can advance fully to the highest committed offset. Returning nothing for the partition would prevent Kafka from ever committing, causing unbounded consumer lag on restart. `WriterManager.getOffsetAndMeta` handles this case explicitly -- when `firstBufferedOffsets` is empty, it falls through to `committedOffsets.map(_.value).max + 1`.

### Monotonicity invariant on globalSafeOffset

`globalSafeOffset` must be **monotonically non-decreasing** within the lifetime of a task instance. If it were allowed to regress (e.g. because an idle writer with a high committed offset was evicted from memory), the master lock and consumer offset would move backwards, and on crash recovery records that were already committed would be replayed. Combined with granular lock GC -- which deletes lock files strictly below `masterOffset` (`globalSafeOffset - 1`) -- the deduplication data for those records may no longer exist, causing data duplication.

`WriterManager` enforces monotonicity by maintaining a per-partition high-watermark (`safeOffsetHighWatermarks`). On each `preCommit` call the calculated offset is floored at the previous high-watermark:

```
globalSafeOffset = max(calculatedSafeOffset, previousHighWatermark)
```

The high-watermark is initialized on first `preCommit` from the master lock offset read during `open()` (i.e., `committedOffset + 1`). This prevents the persistent master lock from regressing when a restarted task receives records for different partition keys than the previous instance (e.g. date-based partitioning where old dates stop appearing).

The high-watermark is cleared in two paths. `close()` clears it for all partitions during a rebalance or task shutdown; because `open()` re-reads the master lock from storage for every newly assigned partition, the high-watermark is then re-initialized from the freshly read master lock offset on the first `preCommit` call after re-assignment. `cleanUp(tp)` clears it for a single partition when `CloudSinkTask.rollback` handles a `FatalCloudSinkError` from a failed `put()` -- the partition remains owned by this task instance, so the master lock in cloud storage is unchanged and the cached eTag stays valid. The high-watermark is re-seeded from the **preserved** master-lock seeked offset on the very next `preCommit` call for that partition (`getOrElseUpdate` re-reads `indexManager.getSeekedOffsetForTopicPartition`), so `globalSafeOffset` cannot regress below the durable master lock floor even though the in-memory watermark was momentarily cleared.

### The exactly-once invariant

Four properties combine to provide exactly-once semantics:

1. **No data loss**: `globalSafeOffset ≤ min(firstBufferedOffset)` across all active writers. Kafka never advances past uncommitted data.
2. **No duplication**: Each writer consults its own granular lock for deduplication. Records that were already committed to storage are skipped on replay. **This property is exactly the one that assumes determinism**: it is correct only if a replayed offset routes back to the key whose granular lock recorded it. When the PARTITIONBY key is not a deterministic function of the record (e.g. a wall-clock SMT), this assumption breaks. The opt-in [`commit.mode=batch`](#partition-batch-commit-mode-commitmodebatch) replaces the per-key granular lock with a topic-partition-level floor `max(masterW(tp), maxBuffered(tp))`, so deduplication no longer depends on key determinism.
3. **Monotonicity**: `globalSafeOffset` never regresses within a task instance. The master lock and consumer offset can only advance, ensuring that GC decisions remain valid and crash recovery never replays a window whose deduplication state was already cleaned up.
4. **One-record-overlap invariant**: Both GC (`cleanUpObsoleteLocks`) and the orphan sweep (`sweepOrphanedLocks`) use thresholds strictly below `masterOffset` (`globalSafeOffset - 1`). This preserves the granular lock at `masterOffset` -- the exact offset that `context.offset(tp, masterOffset)` will replay on restart. Without this lock, `shouldSkip` cannot deduplicate the replayed record, causing duplication.

Together, every record is written to cloud storage **exactly once**.

### Master lock semantics

The master lock stores `committedOffset = globalSafeOffset - 1` when `globalSafeOffset > 0`, or `committedOffset = None` when `globalSafeOffset == 0` (nothing durably committed yet). The minus-one preserves the existing semantic that `committedOffset` means "the highest offset durably committed to storage." On startup, the consumer seeks to this offset, `shouldSkip` returns true for it (since it was already committed), and processing begins at the next offset. When `committedOffset` is `None`, `open()` does not call `context.offset()` and the consumer uses the consumer group position (which `preCommit` keeps at 0 while `globalSafeOffset == 0`).

This is important for three reasons:

1. **Backward compatibility**: If old code reads a master lock written by new code, the value has the same semantic the old code expects. No data loss occurs.
2. **Correctness**: The one-record-overlap-then-skip pattern that the existing `CloudSinkTask.open()` relies on is preserved exactly. Both GC and the orphan sweep use thresholds strictly below `masterOffset` to ensure the granular lock at `masterOffset` is always preserved for deduplication on replay (the **one-record-overlap invariant**).
3. **No false claims at offset 0**: When `globalSafeOffset == 0`, storing `None` avoids the false claim that offset 0 is durably committed. Storing `Some(Offset(0))` would inflate the high watermark on restart and mislead `shouldSkip` into treating offset 0 as already committed when it may still be buffered.

---

## Prerequisite: Deterministic Partition Keys

The exactly-once invariant described above rests on an implicit assumption: **the same Kafka offset must always route to the same partition key (and therefore the same writer and granular lock) on every delivery**. When this holds, the proof is valid. When it breaks, both cross-path duplication and data misplacement become possible, and the two-tier lock system cannot prevent them.

### Why determinism matters

The deduplication mechanism is **per-writer**: each writer's `shouldSkip` consults only its own granular lock. If offset N was committed by Writer A (partition key `date=2024-04-14`) and is later replayed into Writer B (partition key `date=2024-04-15`), Writer B has no record of offset N in its granular lock and will write the record again. The master lock fallback (`getSeekedOffsetForTopicPartition`) protects against some cases -- if the master lock's `committedOffset` is >= N, the new writer's `lastSeekedOffset` will cause `shouldSkip(N)` to return true. But this only holds when the master lock has already advanced past N. In the window between a writer committing and the next `preCommit` updating the master lock, or when the granular lock for the new partition key already has a committed offset from earlier legitimate records that is lower than N, the dedup check fails and the record is written twice -- once under each partition key.

### How Connect SMTs break determinism

Kafka Connect Single Message Transforms (SMTs) run **on every delivery** of a record, including replays after a crash or rebalance. The Connect worker applies the SMT chain before passing records to the sink task's `put()` method. This means the transform output is not part of the durable Kafka record -- it is recomputed each time.

A common customer pattern is to use an SMT to inject the current wallclock time into a header or value field, then partition by that field:

```sql
-- SMT injects processing-time date into header
-- KCQL partitions by that header plus business fields
INSERT INTO bucket:output SELECT * FROM topic PARTITIONBY _header.date, _value.region, _value.category
```

If the SMT uses `System.currentTimeMillis()`, `LocalDate.now()`, `Instant.now()`, or any processing-context-derived value, the injected field changes between the original delivery and any subsequent replay. The partition key changes, the record routes to a different writer, and the determinism prerequisite is violated.

The following sequence diagram shows exactly where the SMT re-executes and how it produces different routing on replay:

```mermaid
sequenceDiagram
    participant Kafka
    participant Worker as Connect Worker
    participant SMT
    participant Sink as Cloud Sink Task
    participant WriterA as Writer A<br/>date=2024-04-14
    participant WriterB as Writer B<br/>date=2024-04-15

    Note over Kafka,WriterB: Original delivery (April 14, 23:58)
    Kafka->>Worker: poll() returns offset 200
    Worker->>SMT: transform(record)
    SMT-->>Worker: header.date = 2024-04-14
    Worker->>Sink: put(records)
    Sink->>WriterA: write(offset 200)
    WriterA-->>WriterA: commit → granular lock A: committedOffset=200

    Note over Kafka,WriterB: Rebalance at 23:59, replay at 00:01
    Kafka->>Worker: poll() returns offset 200 (replay)
    Worker->>SMT: transform(record)
    SMT-->>Worker: header.date = 2024-04-15
    Worker->>Sink: put(records)
    Sink->>WriterB: write(offset 200)
    Note over WriterB: shouldSkip(200)? → checks own granular lock
```

### Failure mode: cross-path duplication

When the partition key changes on replay, a record that was already durably committed under one partition key can be written again under a different one. This happens when the new writer's granular lock has a committed offset lower than the replayed record's offset:

```mermaid
flowchart TD
    A["Offset 200 delivered at 23:58\nSMT stamps date=2024-04-14\nWriter A commits\nGranular lock A: committedOffset=200"] --> B["Rebalance at 23:59\nclose() discards staging files\nMaster lock: committedOffset=200"]
    B --> C["Replay offset 200 at 00:01\nSMT stamps date=2024-04-15"]
    C --> D{"Granular lock B exists\nwith earlier records?"}
    D -->|"Yes: committedOffset=195\n(from legitimate Apr-15 records)"| E{"shouldSkip(200)?"}
    D -->|"No lock exists, falls back\nto master lock offset 200"| F{"shouldSkip(200)?"}
    E -->|"200 > 195 → No"| G["Record WRITTEN AGAIN\nto date=2024-04-15/ path"]
    F -->|"200 <= 200 → Yes"| H["Record correctly skipped"]
    G --> I["DUPLICATION:\nOffset 200 exists in BOTH\ndate=2024-04-14/ AND\ndate=2024-04-15/"]
```

The left branch (granular lock B has `committedOffset=195` from earlier legitimate April 15 records) is the problematic case. The right branch (no granular lock, master lock fallback) happens to be safe in this specific example, but is not a reliable protection -- it depends on the master lock having already been updated past the replayed offset, which is timing-dependent.

The duplication is **cross-path**: both output directories contain the record. Downstream query engines that union-read across date partitions will see the record twice. Engines that read a single partition will see it in the wrong bucket.

### Failure mode: data misplacement

Even when records are not technically duplicated (e.g., the master lock fallback correctly skips them), records that were buffered but not yet committed before the rebalance will be replayed with a new partition key. These records land in the wrong time bucket:

- Offsets 201-210 were buffered in Writer A (`date=2024-04-14`) but not committed before the rebalance.
- `globalSafeOffset` was 201 (the first buffered offset), so Kafka replays from offset 201.
- On replay at 00:01, the SMT stamps `date=2024-04-15`. All ten records are written to `date=2024-04-15/`.
- The data is not lost and not duplicated, but it is in the wrong temporal partition.

For downstream consumers that rely on date-partitioned paths for time-range queries, incremental processing, or retention policies, this misplacement is a form of data corruption.

### Failure mode: silent data loss

The most severe granular-mode failure under wall-clock keys is not duplication or misplacement — it is **silent data loss**. It occurs when a replayed offset routes to a key whose granular lock is *ahead* of that offset:

- At hour 10, Writer W10 (`date=…-10`) buffers offsets 100..199; Writer W11 (`date=…-11`) buffers 200..250.
- A flush commits both. W11's commit succeeds and advances its granular lock to 250. W10's upload fails transiently, so W10 stays in `Uploading` and its records are still only on the local staging file.
- `preCommit` returns `globalSafeOffset = 100` (W10's `firstBufferedOffset`), so the master lock floor is 99.
- A rebalance closes the task before `recommitPending` succeeds; W10's staging file is deleted. Nothing for 100..199 ever reached a final path.
- The task restarts and seeks to the master floor 99, and a wall-clock SMT now stamps hour 11 for the re-delivered 100..199. They route to K11 — whose granular lock is at 250. `shouldSkip` sees `250 >= offset` for every one of 100..199 and skips them all.

The records 100..199 are **gone**: never written to any final path, and permanently skipped on replay. This is loss, not misplacement. The pre-batch recommendation — which claimed the connector never drops data in this situation — was wrong for this case. The data-loss scenario is pinned as a regression test in [`BatchCommitScenarioTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/BatchCommitScenarioTest.scala); the batch-mode counterpart writes the same 100..199 exactly once. The supported fix for non-deterministic keys is [`commit.mode=batch`](#partition-batch-commit-mode-commitmodebatch).

### What IS deterministic (safe for exactly-once)

| Source | Why it is safe |
|--------|---------------|
| Kafka record timestamp (`_timestamp`) | Set by the producer or broker at produce time. Immutable in the Kafka log. Identical on every delivery. |
| Fields in the record value (`_value.event_date`) | Part of the serialized Kafka record. Identical on every delivery. |
| Fields in the record key (`_key.id`) | Part of the serialized Kafka record. Identical on every delivery. |
| Headers set by the **producer** | Written into the Kafka record at produce time. Identical on every delivery. |

### What is NOT deterministic (breaks exactly-once)

| Source | Why it is unsafe |
|--------|-----------------|
| SMT injecting `System.currentTimeMillis()` or `Instant.now()` | Processing-time wallclock. Changes on replay. |
| SMT injecting `LocalDate.now()` or `LocalDateTime.now()` | Processing-time wallclock. Changes on replay, especially near midnight. |
| SMT deriving values from environment variables or hostname | May change after rebalance to a different worker. |
| Any SMT whose output depends on external state (database lookup, API call) | External state may have changed between deliveries. |

### Rolling windows and multiple writers

A common use of wallclock-based partitioning is to organize output into rolling time windows (e.g., daily or hourly directories). At steady state this produces a **rolling window of 1-2 active writers** -- one for the current time bucket and possibly one for the previous bucket during the boundary transition period. This is architecturally well-handled:

```mermaid
flowchart LR
    subgraph partition ["Kafka Partition 0"]
        R1["offset 100\nregion=us"]
        R2["offset 101\nregion=eu"]
        R3["offset 102\nregion=us"]
        R4["offset 103\nregion=eu"]
    end
    subgraph activeWriters ["Active Writers"]
        WA["Writer A\ndate=Apr-14, region=us\n(idle after commit)"]
        WB["Writer B\ndate=Apr-15, region=us\n(active, buffering)"]
        WC["Writer C\ndate=Apr-15, region=eu\n(active, buffering)"]
    end
    subgraph granularLocks ["Granular Locks"]
        LA["lock: date%3DApr-14_region%3Dus\ncommittedOffset=98"]
        LB["lock: date%3DApr-15_region%3Dus\ncommittedOffset=97"]
        LC["lock: date%3DApr-15_region%3Deu\ncommittedOffset=96"]
    end
    R1 --> WB
    R2 --> WC
    R3 --> WB
    R4 --> WC
    WA -.->|"committed, idle"| LA
    WB -.->|"will update on commit"| LB
    WC -.->|"will update on commit"| LC
```

- **Idle writer eviction** keeps the writer map lean: when Writer B or C is created for a given `TopicPartition`, idle writers for that same partition are evicted.
- **Selective commit, barrier-bounded `globalSafeOffset`.** Commit selection can be selective (only the writers that satisfied the trigger are committed; sibling writers stay open), but `globalSafeOffset` continues to observe every active writer's `firstBufferedOffset`. Correctness comes from the BarrierSet in `WriterManager.getOffsetAndMeta`, not from fan-out at commit time. Schema rollover remains an explicit full-TP fan-out path (see [Selective commit fan-out](#selective-commit-fan-out)).
- **Granular lock GC** cleans up old date partition locks once their committed offset falls strictly below `masterOffset` (`globalSafeOffset - 1`), preserving the lock at `masterOffset` for one-record-overlap deduplication on replay.

The number of concurrent writers is not the concern. Multiple writers are architecturally necessary for `PARTITIONBY` and the two-tier lock system handles them correctly. The concern is solely whether the partition key derivation is **deterministic across deliveries**.

### Recommendations

1. **Use record-intrinsic timestamps.** Partition by the Kafka record timestamp or a field set by the producer (e.g., `_value.event_time`, `_value.created_at`). These are immutable in the Kafka log and produce identical partition keys on every delivery.

2. **If an SMT is required**, ensure it derives values exclusively from the record content (key, value, headers, or timestamp), not from processing context. For example, an SMT that reformats `_timestamp` into `yyyy-MM-dd` is safe; an SMT that calls `LocalDate.now()` is not. The `kafka-connect-smt` project's `InsertRecordTimestampHeaders` / `InsertRollingRecordTimestampHeaders` / `InsertFieldTimestampHeaders` / `InsertRollingFieldTimestampHeaders` are record-derived and safe here.

3. **If wallclock partitioning is unavoidable**, use [`commit.mode=batch`](#partition-batch-commit-mode-commitmodebatch), which is the supported configuration for non-deterministic PARTITIONBY keys. In the default granular mode, wall-clock keys are not merely a duplication/misplacement hazard: a replayed offset that routes to a key whose granular lock is *ahead* of it is **silently dropped** (see [Failure mode: silent data loss](#failure-mode-silent-data-loss)). Batch mode removes this exposure by deduplicating against a topic-partition-level floor rather than a per-key lock. As of the check below, this is no longer just a recommendation for the granular/wallclock combination -- it is enforced at startup.

### Startup validation: known wallclock SMTs are rejected under granular commit mode

The connector fails to start (`ConfigException`, task goes `FAILED`) rather than silently risking loss/duplication/misplacement when **all three** of the following hold:

- Exactly-once is enabled (`connect.<prefix>.exactly.once.enable=true`, the default), and
- Commit mode is at its default, `connect.<prefix>.exactly.once.commit.mode=granular` (batch mode is exempt -- see [Partition-batch commit mode](#partition-batch-commit-mode-commitmodebatch)), and
- KCQL `PARTITIONBY` references a `_header.<name>` field whose header is injected by one of the five wallclock SMTs shipped in `kafka-connect-smt`: `InsertWallclockHeaders`, `InsertRollingWallclockHeaders`, `InsertWallclock`, `InsertRollingWallclock`, `InsertWallclockDateTimePart`.

The check reads the connector's `transforms` chain and the relevant SMT's own config (`header.prefix.name` for the multi-header SMTs, `header.name` for the single-header ones) to compute exactly which header name(s) that SMT will produce, then compares them against the header name(s) used in `PARTITIONBY`. It is implemented once in `CloudSinkBucketOptions` (`kafka-connect-cloud-common`, delegating to `WallclockPartitionKeyValidator`) and therefore applies identically to S3, GCP Storage and Azure Data Lake Gen2.

This is a targeted, class-name-based check against the five SMTs above; it does not detect a customer's own custom SMT that stamps a wallclock value into a header under a different class name. The general guidance in Recommendations above still applies to that residual case.

The remedy is one of: set `connect.<prefix>.exactly.once.commit.mode=batch` (recommendation 3, the supported fix -- key determinism stops mattering), partition by a deterministic key instead (recommendation 1/2), or set `connect.<prefix>.exactly.once.enable=false` (accept at-least-once). There is no override flag -- this is a hard failure by design.

---

## Lifecycle: How It All Fits Together

### Single-threaded contract

Kafka Connect calls `put` and `preCommit` on the same thread per task. The correctness of the `globalSafeOffset` computation depends on this guarantee: because there is no concurrent delivery of records during `preCommit`, the snapshot of `firstBufferedOffset` values is stable at the time `preCommit` runs. If this contract were ever violated (e.g. by an async delivery path), the `globalSafeOffset` could be computed over an inconsistent view of writer states, undermining the data-loss prevention invariant. All analysis in this document assumes the single-threaded contract holds.

### Normal operation

1. **Startup** (`open`): The index manager reads only the master lock to get the last known safe offset. Granular locks are **not** read at startup -- they are lazily loaded when the first record for a given partition key arrives (see "Lazy loading and in-memory cache" for the full cache lifecycle). If no granular lock file exists yet (e.g. fresh deployment or new partition key), the writer falls back to the master lock offset for its `shouldSkip` decisions.

2. **Writing**: Records arrive from Kafka. Each record is routed to the appropriate writer based on its partition values. The writer tracks its `firstBufferedOffset` (the offset of the first record it received since the last commit) and `uncommittedOffset` (the latest offset it has received).

3. **Commit** (flush): When a writer's commit policy is satisfied (record count, file size, or time interval), it uploads its file to cloud storage and updates its **granular lock** with the new `committedOffset`.

4. **preCommit**: Kafka Connect periodically asks the connector what offsets are safe to commit. The connector computes `globalSafeOffset` as described above and returns it to Kafka Connect. In **PARTITIONBY mode**, `preCommit` writes the master lock via `updateMasterLock`, schedules garbage collection of obsolete granular locks (see below), and returns `globalSafeOffset`. If the master lock update fails, `preCommit` returns no offset for that partition -- Kafka Connect does not advance the consumer offset, preserving exactly-once semantics. After a failed write, `confirmMasterFenced` re-reads the master lock once and decides (see [Ownership epoch](#ownership-epoch)): a different owner or a newer epoch means another instance has taken the partition over, so it is marked fenced and the task fails on its next `put()`; a lock carrying this instance's `lockUuid` and epoch with a new version means the write landed and only its response was lost, so that version is adopted and the next cycle writes from it; anything else (the lock is still the cached version, or cannot be read) is transient, the cached eTag is kept and the next `preCommit` cycle retries. In **non-PARTITIONBY mode**, `preCommit` does **not** call `updateMasterLock` because `Writer.commit()` already maintains the master lock via `indexManager.update()` -- the two methods write to the same lock file path with the same committed offset, so the `preCommit` write would be redundant. Skipping it halves the master lock write frequency and avoids one eTag-conditional cloud API call per `preCommit` cycle. The local high-watermark (`safeOffsetHighWatermarks`) is still updated to preserve the monotonicity invariant.

5. **Crash recovery**: On restart, the index manager reads only the master lock. Writers are not recreated upfront -- they are created on demand as records arrive. When a writer is first created for a given partition key, `ensureGranularLock` reads the granular lock from storage. If the lock contains a `PendingState` (from a crash mid-commit), the pending upload/copy operations (and a Delete in locks from older versions) are resolved before the writer proceeds. This means granular locks for partition keys that do not receive new records after restart are never read at all, avoiding unnecessary I/O. The consumer resumes from the master lock's offset, and `shouldSkip` uses the lazily-loaded granular lock (or falls back to the master offset) for per-writer deduplication.

### In-place rollback after a fatal `put()` error (LC-2451 / ZD-2451)

During normal operation a `put()` call can surface a `FatalCloudSinkError` -- for example, when a transient GCS upload error is promoted to fatal by `PendingOperationsProcessors`. `CloudSinkTask.handleErrors` detects that `error.rollBack() == true` (the invariant of `FatalCloudSinkError`) and calls `rollback(topicPartitions)` → `WriterManager.cleanUp(tp)` for each affected partition. Unlike a rebalance or shutdown, **the partition is still assigned to this task instance** and the master lock file in cloud storage has not changed.

#### What `cleanUp` does in the rollback path

- Closes all writers for the partition and removes them from the `writers` map.
- Clears `safeOffsetHighWatermarks(tp)` so the next `preCommit` re-seeds the floor from the master lock.
- Calls `indexManager.evictAllGranularLocks(tp)` so a fresh writer for this partition reloads its dedup floor from storage rather than reading stale cached offsets.
- **Does NOT call `indexManager.clearTopicPartitionState(tp)`** -- this deliberately preserves `seekedOffsets` and `topicPartitionToETags` in `IndexManagerV2`.

#### Why preserving master-lock state is correct

The eTag stored in `topicPartitionToETags` was obtained the last time this task successfully wrote the master lock (or read it during `open()`). Because the partition is still owned by the same task instance and no other task has modified the master lock, the cached eTag still matches the live object in GCS. Clearing it (the pre-fix behaviour) left `IndexManagerV2.updateMasterLock` with no eTag to supply to the `If-Match` precondition, causing it to return `Left(FatalCloudSinkError("Master index not found", tp))`. `WriterManager.getOffsetAndMeta` catches that `Left`, logs it at ERROR level, and returns `None` -- which causes `preCommit` to emit no offset for the partition. Since Kafka Connect never received an updated consumer offset, the consumer group perceived the task as stuck and consumer lag grew without bound, even though record writes continued to land successfully in GCS.

#### Kafka Connect retry behaviour

After `handleErrors` calls `rollback` and throws `ConnectException`, the Connect framework retries `put()` with the same batch of records (controlled by `errors.retry.delay.max.ms` / `RetryErrorPolicy`). Critically, `open()` is **not** called between the failure and the retry -- there is no rebalance, no re-read of the master lock, and no rebuild of `topicPartitionToETags`. The retried `put()` creates new writers for the partition. On the subsequent `preCommit`:

1. `safeOffsetHighWatermarks` is empty for the partition (cleared by `cleanUp`), so `getOrElseUpdate` calls `indexManager.getSeekedOffsetForTopicPartition(tp)` -- which reads from the **preserved** `seekedOffsets` -- to set the floor.
2. `updateMasterLock` finds the **preserved** eTag in `topicPartitionToETags` and proceeds with the conditional write normally.
3. Consumer offset advance resumes.

#### Relationship to zombie-fencing

The "no eTag refresh on failure" rule in `updateMasterLock` prevents a zombie task from re-reading the current eTag from storage and stealing the new task's fencing token after an eTag mismatch. The `cleanUp` scenario is different in kind: no write was attempted at all (the error occurred before `updateMasterLock` was reached), so the cached eTag is not stale -- it is still the correct fencing token for this task. Preserving it is therefore safe and required, not in tension with the fencing rule. On the fixed code, a cache miss in `updateMasterLock` can only be reached through `clearTopicPartitionState`, which is now called exclusively by `closePartitions` (the partition was revoked; its writers were closed first) and by `IndexManagerV2.open()`'s parTraverse failure rollback -- neither leaves a live writer for the partition, and only a fresh `open()` makes it writable again.

### Master lock fallback for new and GC'd partition keys

When `createWriter` initializes a PARTITIONBY writer, it first attempts to load the writer's granular lock via `getSeekedOffsetForPartitionKey`. If the granular lock does not exist in storage (returns `Right(None)`), the writer falls back to the master lock offset via `getSeekedOffsetForTopicPartition`. This master lock offset becomes the writer's `lastSeekedOffset`, which `shouldSkip` uses as a deduplication floor: any offset at or below `lastSeekedOffset` is treated as already committed and skipped.

**Why it is safe.** When `globalSafeOffset == 0`, `updateMasterLock` stores `None` (not `Some(Offset(0))`), so `getSeekedOffsetForTopicPartition` returns `None` and the fallback produces `None.orElse(None) = None` -- no false skip of offset 0. When `globalSafeOffset > 0` (e.g. 105), the master lock stores `Some(Offset(104))`, so the fallback provides `Some(Offset(104))` as the deduplication floor. Since the Kafka consumer is at offset 105+, new records are above 104 and `shouldSkip` returns false. On crash recovery, offset 104 routes to its original writer (deterministic keys) whose granular lock is preserved by the GC threshold. The fallback only participates when no granular lock exists, and in that case the master lock offset is the best available deduplication floor.

**Interaction with GC.** The GC threshold (`< globalSafeOffset - 1`) preserves the granular lock at `masterOffset`. The fallback provides a second layer of defense: if the GC threshold were accidentally loosened in a future change (e.g. `<` changed to `<=`), the granular lock at `masterOffset` would be deleted, but the master lock offset would still prevent duplication of the replayed record at `masterOffset`.

**Interaction with manual consumer rewind.** Without the fallback, rewinding the consumer below `globalSafeOffset` causes full duplication of records whose granular locks were GC'd -- the writer starts with `lastSeekedOffset = None` and re-writes every record. With the fallback, `shouldSkip` uses the master lock offset as a floor, correctly skipping records at or below the master lock's `committedOffset`. Duplication is limited to records above the master lock offset (which may have been committed by individual writers but not yet reflected in a `globalSafeOffset` update).

**Interaction with the orphan sweep.** The sweep uses the same threshold as GC (`committedOffset < masterOffset`) and the same cache-gated drain. If a sweep deletes a granular lock and a new writer is subsequently created for that partition key, `ensureGranularLock` creates an empty lock and `getSeekedOffsetForPartitionKey` returns `None`. The fallback provides the master lock offset, preventing the writer from re-processing already-committed records. The recreated lock is confirmed against the master lock before it is cached (see [Ownership epoch](#ownership-epoch)), so a zombie that recreates it after the new owner's sweep or GC deleted it is fenced rather than served the stale master floor.

### Garbage collection

Over time, granular lock files accumulate. GC is split into two phases: a synchronous **enqueue** phase that runs inline during `preCommit`, and an asynchronous **drain** phase that runs on a background timer.

#### Enqueue phase (synchronous, inside `preCommit`)

After a successful master lock update, `cleanUpObsoleteLocks` identifies obsolete granular locks -- those whose `committedOffset` is strictly below `masterOffset` (`globalSafeOffset - 1`), **or** whose `committedOffset` is unset (empty locks created by `ensureGranularLock` but never committed to) -- and that do not belong to an active writer. The threshold preserves the granular lock at `masterOffset` itself, which is needed by `shouldSkip` to deduplicate the one-record overlap on replay. Empty locks carry no durable data, so deleting them cannot affect the lock at `masterOffset`; without this branch, abandoned eTag-only entries would never be evicted from the in-memory cache once their writer is gone, and would never be enqueued for cloud-storage deletion. For each obsolete entry it:

1. Evicts the entry from the in-memory `granularCache` immediately.
2. Enqueues the cloud storage path of the lock file onto a `ConcurrentLinkedQueue` (`gcQueue`).

This phase performs **no cloud I/O** and returns immediately, so it cannot contribute to `preCommit` latency or cause `offset.flush.timeout.ms` breaches.

Two safety guards apply to the enqueue decision:

1. **Master lock durability gate**: GC only runs after the master lock has been successfully updated. If the master lock update fails, GC is skipped entirely. This prevents the scenario where granular locks are deleted but the master lock still points to an old offset -- on crash recovery, the consumer would seek to the stale master offset but the granular locks needed for deduplication would be gone, causing data duplication.

2. **Writer map exclusion**: Lock files for partition keys that currently have a writer in the `writers` map are never enqueued, regardless of the writer's state. Idle writers are eagerly evicted whenever a new writer is created for the same `TopicPartition` (see "Idle writer eviction"), and the cache entry is evicted at the same time. Once evicted, the lock file in cloud storage becomes an orphan for the periodic sweep, or is re-read from storage if a new record for that partition key triggers `createWriter` → `ensureGranularLock`.

#### Drain phase (asynchronous, background timer)

A `ScheduledExecutorService` runs a `drainGcQueue` task at a configurable interval (`connect.<prefix>.indexes.gc.interval.seconds`, default 300 seconds). On each tick:

1. The queue is drained into a local buffer. Items for a partition this task no longer holds, or is fenced from, are dropped and counted in `GcLocksSkippedRevoked`.
2. The remaining paths are grouped by bucket.
3. Each bucket's paths are chunked and deleted via `storageInterface.deleteFilesIfMatch`. A granular-lock chunk holds the smaller of `connect.<prefix>.indexes.gc.batch.size` (default 1000) and the most objects the store sends as one conditional delete request (`StorageInterface.conditionalDeleteMaxObjects`: 1000 on S3 with batch delete on, 100 on GCS, 1 on Azure and on S3 with batch delete off). A chunk also never holds the same path twice: the queue can hold one path twice (a key queued, reloaded and queued again, or a sweep item next to a cleanup item), and S3 answers a `DeleteObjects` that repeats a path one `DeleteObject` per entry, so a repeat starts a new chunk. So each delete request has its own reclaim check (below), whatever `gc.batch.size` is; `.lock.tmp.<uuid>` orphans go `gc.batch.size` at a time; on S3 with batch delete the sink lowers a `gc.batch.size` above 1000 to 1000 at startup, so each chunk is one `DeleteObjects`. **Every granular-lock delete is conditional on the version GC selected**: the token of the cache entry `cleanUpObsoleteLocks` evicted (the version this task last loaded, took over or wrote), or the token of the orphan sweep's read. On S3 this is `DeleteObjects` (up to 1,000 keys per call) with a per-object `ETag`, or `DeleteObject` with `If-Match` when `connect.s3.delete.mode` turns batch delete off; on GCS one `StorageBatch` per chunk, with an `ifGenerationMatch` on each delete, which the SDK sends as one HTTP batch request (it holds up to 100 deletes); on Azure one path delete per object with `If-Match`. A lock another writer has rewritten since it was selected (a new owner's take-over, or this task reclaiming the key and committing it) is refused by the store, left in place and counted in `GcLocksSkippedChanged`; the item is dropped, not retried. A lock already gone counts as deleted. `.lock.tmp.<uuid>` orphans are deleted by path (`deleteFiles`): they are never a live lock.
4. Delete failures are logged at WARN level but do not propagate -- orphaned lock files are harmless. A failed item is re-enqueued for a bounded number of retries while its partition is still held; once the retries are used up, or the partition is closed (a close drops its queued items, see "Task shutdown"), the file is left for the periodic orphan sweep (see "Orphaned lock sweep" below), or stays in storage if the sweep is disabled. They do not affect correctness.

Partial batches (fewer items than `gcBatchSize`) are deleted normally -- the batch size is an upper bound, not a minimum. Every non-reclaimed enqueued path is deleted on the next drain tick (unless rewritten since, as above) regardless of how many items are queued. A failed delete is retried with the same token, so a retry never deletes a lock rewritten after it was selected.

A reload alone does not rewrite a lock, so the token cannot refuse that delete. The drain therefore runs the reclaim filter right before each `.lock` chunk is sent: a key that is back in the granular cache (`granularCache.containsKey(tp, pk)`, because the `put()` thread created a writer for it before the drain ran or while earlier deletes were in flight) is **reclaimed**, so its item is skipped and counted in `GcLocksSkippedReclaimed`. The lock is needed by the new writer and must not be deleted. A chunk is never more than one storage request, so the filter runs right before every storage request on every store. A reload that lands during the one delete request covering its key can still lose its lock: on S3 with batch delete on that request is the chunk's `DeleteObjects` (up to 1000 keys), on GCS it is the chunk's HTTP batch request (up to 100 deletes), and on Azure and on S3 with batch delete off it is the key's own delete. That key's next commit then fails its lock write after the temp upload and before anything reaches a final path, so the task fails. Kafka Connect does not restart a FAILED task by itself (see [Ownership epoch](#ownership-epoch) for the ways to restart it); once restarted, the task replays from the master floor, where the key's skip floor is the master floor: no record is lost and none is written twice.

**Why the conditional delete matters**: the reclaim filter only sees this task's own cache. It cannot see a new owner that took the partition over after this task queued a key (a zombie's drain), nor a key this task reclaimed once its cache was evicted (the final drain at `stop()` without `close(partitions)`, after the writers' close). A by-path delete in either case removed a live lock: the owner's next commit on the key failed the task, and once it was restarted the key's dedup floor fell back to the master floor, so replayed records were written again. The delete now fails on the changed version instead. A lock nobody rewrote is below the master floor every later owner inherits, so deleting it is safe: the next writer of the key falls back to that floor.

#### Task shutdown

Kafka Connect calls `close(allPartitions)` before `stop()`. `CloudSinkTask.close(partitions)` calls `WriterManager.close(partitions, Revoke)`, which closes the writers of exactly those partitions (best-effort forced master-lock write first, in granular mode), discards their staging files and per-partition offset state, and evicts their granular lock cache entries via `evictAllGranularLocks`, and then `indexManager.closePartitions(partitions)` (in a `finally`, so the release runs even if closing the writers throws). `closePartitions` **drops** the GC items queued for those partitions -- it does not run them -- and then clears their state (`clearTopicPartitionState` plus the granular cache). The dropped items are counted in `GcLocksSkippedRevoked` and logged at INFO: the partition is no longer this task's to clean up. **Shutdown cleanup promise**: closing a partition (on a revoke or before `stop()`) does not delete its obsolete granular locks; they stay in storage until the orphan sweep (`indexes.gc.sweep.*`) reaps them. The final synchronous drain in `indexManager.close()` (from `stop()`) then finds nothing left for the closed partitions. When `stop()` runs without a `close(partitions)` first, the writers' close has evicted the granular cache, so the final drain's reclaim filter sees nothing; the drain is still safe because each delete is conditional on the version selected: a key reclaimed and rewritten since (for example queued at offset 3, rewritten to 12 while the master stays at 9) keeps its lock, and with it its dedup floor. The `indexManager` reference (along with its internal state) is set to `null` immediately after `close()` returns and is garbage-collected.

#### Rebalance (partition reassignment)

During a rebalance `stop()` is **not** called. Kafka Connect passes `close(partitions)` exactly the revoked partitions and `open(partitions)` exactly the newly assigned ones: with the eager protocol that is `close(all)` followed by `open(all)`; with cooperative rebalancing a partition kept across the rebalance appears in neither call, and a revoke that adds nothing calls `close(revoked)` only (no `open()`). Connect never rewinds a retained partition's consumer position, so whatever a close discarded for it would never be re-delivered. `close(partitions)` is therefore the only source of truth for a revoke, and it touches nothing else: `WriterManager.close(partitions, Revoke)` closes only the revoked partitions' writers, and `closePartitions` releases only their index state (as on shutdown, above). A retained partition keeps its writers, staging files and buffered records, its safe-offset high watermark, last-written and last-returned offsets, batch dedup floor and post-`cleanUp` force flag, and in the index manager its held epoch, master eTag and granular cache entries, even one whose master lock has never recorded an offset. `open()` never infers a revocation from what it was not given. `open()` takes ownership of every partition it receives with a new epoch, so after an eager `close(all)`/`open(all)` the task re-takes every partition. A revoked partition's fence is cleared with the rest of its state, so a partition this task was fenced on and has since given up does not fail the next `put()` for the partitions it keeps.

**Best-effort background-thread gate**: Between `close()` and the next `open()` there is a window where background threads could still run. To minimize this, `CloudSinkTask.close()` calls `indexManager.suspendBackgroundWork()` before `writerManager.close()`, which sets a `@volatile var acceptingWork = false` flag on `IndexManagerV2`. The scheduled executor lambdas check this flag before invoking `drainGcQueue` or `sweepOrphanedLocks` -- if false, the invocation is skipped. `open()` sets the flag back to `true` after processing the new assignment, and so does `closePartitions` when this instance still holds an ownership epoch for some partition: a cooperative revoke that adds nothing calls `close(revoked)` only, with no `open()`, and the retained partitions' GC drain and sweeps must keep running. After a close of every held partition (an eager rebalance, or before `stop()`) the flag stays `false` until the next `open()`.

This is a **best-effort gate, not mutual exclusion**: the volatile flag cannot stop a background thread that has already entered `drainGcQueue()` or `sweepOrphanedLocks()` at the instant the flag is flipped. In-flight executions are not fully safe:

- **`drainGcQueue()`**: Processes items that were enqueued before the rebalance by `cleanUpObsoleteLocks`, identified as obsolete (committed offset strictly below `masterOffset`, no active writer). If the partition is handed over meanwhile and the new owner takes a selected lock over before the delete lands, the delete is refused on version and the lock stays. A lock the new owner has not touched is below the floor it inherits.
- **`sweepOrphanedLocks()`**: Issues LIST and GET API calls (plus a sweep-marker write) on revoked partitions. Any `GcItem`s it enqueues for a partition after its close has cleared it are discarded by the next `drainGcQueue()` run, because the drain's `seekedOffsets.contains` check returns false. If the partition has been re-opened by then they are drained, and their deletes are conditional on the version the sweep read, as above.

On the **shutdown path** (`close()` → `stop()`), the flag stays false. The final synchronous `drainGcQueue()` in `IndexManagerV2.close()` is called directly (not through the scheduled lambda), so it bypasses the gate and runs regardless of the flag's value.

#### Orphaned lock sweep

`cleanUpObsoleteLocks` only operates on lock entries present in the in-memory `granularCache`. Granular lock files from prior runs that no longer receive data are never loaded into the cache and therefore never cleaned up by the regular GC. Over time with high-cardinality `PARTITIONBY` and evolving partition keys, these orphaned lock files accumulate in cloud storage.

To address this, a **periodic orphan sweep** runs on a separate `ScheduledExecutorService` (`sweepExecutor`), decoupled from the regular GC drain timer. Each task sweeps only its own partitions. The sweep is a **discovery-only** phase -- it lists lock files in cloud storage, filters them, and enqueues `GcItem`s into the existing `gcQueue`. Actual deletion is handled by `drainGcQueue` on the existing `gcExecutor`, which applies the same cache-gated reclaim check as regular GC items, and deletes each lock only at the version the sweep read.

**Scheduling**: The sweep executor fires at the configured `gcSweepIntervalSeconds` interval (default 86400s = 24h). A **persistent sweep marker file** (`sweep-marker.json`) is stored per topic-partition, under the same `.locks/<topic>/<partition>/` directory as the granular locks. The marker stores `lastRunEpochMillis` and `nextRunEpochMillis`. Each partition is swept independently: before scanning a partition, the sweep reads the existing marker (capturing its eTag) and then writes a new marker using an **eTag-conditional write** (write-before-sweep pattern). When the marker file does not yet exist, a `NoOverwriteExistingObject` precondition (`ifNoneMatch("*")`) is used; when the marker exists but has expired, an `ObjectWithETag` precondition (`ifMatch(eTag)`) is used. This makes the read-then-write an atomic check-and-set: if two tasks temporarily believe they own the same partition after a rebalance, only one task's conditional write succeeds -- the other receives an eTag mismatch error and skips the sweep for that partition. A partition whose marker has not yet expired is skipped without attempting a write. On rebalance, the marker travels with the partition -- the new task reads the existing marker and respects its schedule, preventing premature re-sweeps. This ensures that a crash mid-sweep does not trigger an immediate re-sweep on restart -- the markers persist across restarts and rebalances.

**Filtering**: For each owned `TopicPartition`, the sweep calls `listFileMetaRecursive` to enumerate lock files, then applies:

1. **Recency filter**: Files with `lastModified` newer than `gcSweepMinAgeSeconds` are skipped without a GET read (configured via `connect.<prefix>.indexes.gc.sweep.min.age.seconds`, default 86400 = 24h).
2. **Cache exclusion**: Files whose partition key is already in `granularCache` are skipped (already tracked by regular GC).
3. **GET cap**: A global budget of `gcSweepMaxReads` GET requests per sweep cycle across all partitions (configured via `connect.<prefix>.indexes.gc.sweep.max.reads`, default 1000), including the master re-check below (lock reads stop one short of the remaining budget, so it always fits). A pass therefore needs at least 2 reads, one lock read and the re-check: a configured value below 2 is still accepted but treated as 2, with a WARN at task start, since a budget of 1 would read no lock and delete nothing while every pass still wrote its sweep marker. When fewer than 2 reads remain, the remaining partitions are deferred to the next cycle: their sweep markers are not written, so they are due again on the next cycle. Within a partition each pass starts after the last lock the previous pass read and wraps around (an in-memory cursor, lost on restart), so locks retained at the start of a listing cannot use up every pass's budget and starve obsolete locks listed after them.
4. **Offset comparison**: The lock file is read and its `committedOffset` is compared against the master lock offset (`seekedOffsets.get(tp)`). Only lock files with `committedOffset` strictly below `masterLockOffset` are enqueued as orphans. The strict-less-than preserves the granular lock at `masterOffset` itself, which is needed by `shouldSkip` to deduplicate the one-record overlap on replay. This matches the threshold used by `cleanUpObsoleteLocks` (`committedOffset < globalSafeOffset - 1`). In addition, lock files with **no `committedOffset` and no `PendingState`** (empty locks created by `ensureGranularLock` but never committed to) are also enqueued: they carry no durable data, the recency filter has already proved they are not freshly created, and the cache filter has already proved no active writer is using them. Without this branch, empty locks would accumulate indefinitely in cloud storage under high-cardinality `PARTITIONBY` with churning keys.

A lock with a `PendingState` (over a committed offset, or over none: the shape a key's first commit writes, left by a task that died mid-chain) is enqueued only when its `pendingOffset` is also strictly below the master offset. Replay starts at the master offset, so a chain wholly below it is never re-delivered; a chain at or above it is left for the owner's load-time recovery, which alone can deduplicate its records. A 0-byte lock (a listing that reports its size, as ADLS does, shows it) is read like any other, so the delete carries the version the read saw and a lock repaired since the listing is judged by its content.

5. **Ownership re-check**: after its lock reads, and only when it selected something, the sweep reads the master lock once and enqueues the selected locks only while the master still carries this task's own last write. A new owner's `open()` always rewrites the master, so a match shows nobody took the partition over before the read; any later take-over changes the lock's version and the conditional delete fails. This covers what the epoch read rule cannot: a lock another instance holds at the *same* epoch (two clock-only epochs over a missing master). A mismatch skips the partition for this cycle (`SweepSkippedOwnershipLost`); a master under a higher epoch also fences the partition. Once a lock read fences the partition, the sweep reads no more of it.

Partitions without a master lock offset in `seekedOffsets` (e.g. brand-new partitions that have never had a commit) are also skipped -- there is no safe baseline to compare against.

**Configuration**:

- `connect.<prefix>.indexes.gc.sweep.enabled` -- enable or disable the orphan sweep (default `true`).
- `connect.<prefix>.indexes.gc.sweep.interval.seconds` -- interval between sweep runs (default 86400 = 24h).
- `connect.<prefix>.indexes.gc.sweep.min.age.seconds` -- minimum age (in seconds) a lock file must have before the sweep considers it for deletion (default 86400 = 24h).
- `connect.<prefix>.indexes.gc.sweep.max.reads` -- per-cycle GET cap across all partitions (default 1000; values below 2 are treated as 2, with a warning).

**Exactly-once safety**: The sweep preserves exactly-once guarantees because (a) only lock files with `committedOffset` strictly below `masterOffset` are enqueued, meaning their data has already been committed and the lock at `masterOffset` itself is always preserved for one-record-overlap deduplication; (b) `drainGcQueue` checks `granularCache.containsKey` before deleting, and the delete is conditional on the version the sweep read, protecting any file reclaimed or rewritten since, by this task or a new owner; (c) if a deleted lock is later needed by a new writer, `ensureGranularLock` recreates it and the writer falls back to the master lock offset for deduplication, and the recreated lock is confirmed against the master lock first, so a zombie that recreates it is fenced rather than served; and (d) the sweep never writes to lock files, so writers' eTags are unaffected.

### Zombie task and temp-upload fencing

When indexing is enabled, each writer commit follows a two-phase protocol:

1. **Phase 1 -- Upload**: The local staging file is uploaded to a temporary path under `.temp-upload/<topic>/<partition>/<UUID>/...`.
2. **Phase 2 -- Copy**: The file is moved from the temporary path to the final output path. `mvFile` removes the temporary file as part of the move, so there is no separate delete step.

Locks written by older versions may hold `[Copy, Delete]` or `[Delete]`. Recovery still runs the Delete, and a 404 counts as success.

Each phase is followed by an eTag-conditional update of the writer's lock file (granular or master). The eTag acts as a fencing token: if two tasks overlap (a "zombie" that woke up after a GC pause, and the new task that took over after a rebalance), only one can succeed at the conditional lock update. The other's update fails with an eTag mismatch.

**From this release, `open()` rewrites the master lock in both commit modes** (an eTag-conditional "ownership bump"; see [Master-lock bump at `open()`](#master-lock-bump-at-open-both-modes)). This moves the fence from the new owner's *first commit* to its *`open()`*: a zombie holding a pre-rebalance master eTag is fenced the moment the new owner opens the partition, rather than surviving until the new owner happens to write the lock. The two-phase description above still applies to granular-mode per-key locks; the bump adds an earlier fence at the master level, and — being mode-independent — fences a zombie of *either* mode against an opener of *either* mode. Pinned by [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala).

**Critical invariant**: The fencing guarantee depends on eTags being held exclusively in memory and never re-read from shared storage during a commit. If a task discards its eTag and re-reads the current eTag from storage, it effectively steals the new task's fencing token, defeating the mechanism. For this reason, `updateForPartitionKey` treats a granular lock eTag cache miss as a `FatalCloudSinkError` rather than transparently re-reading from storage. Similarly, `updateMasterLock` does not refresh its cached eTag on write failure. The granular cache uses no automatic eviction (see "Lazy loading and in-memory cache"), so the only way an active writer's eTag can be missing is through explicit lifecycle eviction (writer close, partition reassignment, or idle-writer eviction) -- all of which invalidate the writer, not just the cache entry.

Two distinct eTag rules co-exist and are not in tension:

1. **No re-read on write failure** (`updateMasterLock` / `updateForPartitionKey`): After a conditional write to cloud storage fails (network error, eTag mismatch), the cached eTag is not refreshed from storage. The one exception is the lost-response case of the master lock: when the re-read lock carries this instance's `lockUuid` and held epoch, it can only be this instance's own write, and its version is adopted (see [Ownership epoch](#ownership-epoch)). A lock written by anyone else is never adopted: it fences the partition instead.

2. **Cache miss is a fail-loud signal** (`updateMasterLock` returning `FatalCloudSinkError("Master index not found")`): Before the LC-2451 fix, `WriterManager.cleanUp` could clear the master eTag from the cache while the partition was still owned by the task and no write failure had occurred. This is a different scenario: no write was attempted, the cached eTag was simply discarded, and re-reading from storage would have been safe. The fix ensures this scenario cannot arise: `clearTopicPartitionState` is now called only by `IndexManagerV2.open()`, which immediately follows it with a fresh master lock read. A cache miss in `updateMasterLock` therefore indicates a code path that bypassed `open()` -- a programming error, not a zombie-fencing scenario -- and failing loudly is the appropriate response.

#### Ownership epoch

eTags alone fence a zombie only at the lock it next writes, and only after it fails to write it. Every lock (master and granular, both modes) therefore also carries an **ownership epoch**, so an instance can tell from any lock it reads that a newer owner has taken the partition over:

- **Assigned on `open()`**: the ownership bump stamps `epoch = max(previous + 1, wall clock millis)`, where `previous` is the epoch on the lock it replaces. Between owners running this version the `+ 1` makes epochs strictly increasing whatever the clocks say; after an older version dropped the field, the clock keeps the new epoch above every epoch written before.
- **Stamped on every write**: every lock this instance writes carries its held epoch, including intermediate `PendingState` checkpoints. A write with no held epoch fails fatally rather than write an unstamped lock. The field is omitted when unset, and older connector versions ignore it.
- **Taken over on load**: when this instance loads a granular lock that carries an *older* epoch (written by a previous owner, or by this instance in an earlier ownership episode), it rewrites the lock with its own owner and held epoch before caching it or driving its `PendingState` chain, committed offset and pending state unchanged, conditional on the version it just read. Every token an older instance still holds for that key then fails its next conditional write, and a reload by that instance reads the newer epoch and is fenced (below). Without this a zombie that still held the token it used before the rebalance would win its next commit on the key, and the legitimate owner's next commit would fail. A lock already at the held epoch and written by this instance (an idle eviction and reload) is cached as read, with no write. A lock at the held epoch written by another instance is taken over like an older one: with a missing or 0-byte master lock two instances can both take the clock-only epoch, and the master lock then decides between them (the one that did not write it is fenced at its next master-lock write). If the take-over write fails (another instance wrote the key in between, the write landed but its response was lost, or a transient write error), the lock is re-read and decided again: a newer epoch fences this instance, its own epoch and owner is its landed write and is used as stored, and an older epoch (or its own epoch under another owner) is taken over again, up to three writes in all. Every failed write is re-read, the last included, so a final write that landed with its response lost is adopted; an older epoch still there after the third write is a plain retriable error, not a fatal one: nothing shows this instance was replaced (the writes may just have failed transiently), so `error.policy=RETRY` re-delivers the record and the next load takes the key over afresh. A re-read that itself fails is an error too. Neither caches anything or writes with a token this instance has not claimed. Cost: one extra PUT per loaded older-epoch key per ownership episode (so after each rebalance or restart, as keys receive records again), on the load path only; commits make no extra requests.
- **Empty locks are confirmed before they are cached.** A create-if-absent proves only that no lock exists for the key, not that the creator still owns the partition. Without a further check, a zombie whose key's lock the new owner's GC had legitimately deleted would recreate it under its old epoch and commit records the new owner has already written: for a key it never loaded, the token of the lock it just created is the only check its commits have to pass. So before any load path caches a token for an **empty** lock (no committed offset and no pending state, a lock this instance has just created included), it reads the master lock once and caches the token only if that read shows this instance's `lockUuid` at an epoch no newer than the one it holds. This applies to a create on not-found; to a take-over of an empty lock (older epoch, or the same epoch under another owner); to a reload of this instance's own empty lock with nothing cached; and to a 0-byte blob, repaired or cached (defence in depth: only older versions write 0-byte blobs). A lock with a committed offset or a pending state is cached as before: after the new owner's delete, only an empty lock can carry a stale epoch.
  - **Outcomes.** Another owner, or a higher epoch, marks the partition fenced (`PartitionsFenced`) and refuses the load, so nothing is cached, no pending state or final object is written for the key, and the task fails at the start of its next `put()`. A missing or 0-byte master lock fails the task fatally without fencing: `open()` wrote it, so it was deleted or corrupted since, and a restart's `open()` repairs it. Any other read error is a non-fatal error no error policy may swallow; under `error.policy=RETRY` the re-delivered record finds this instance's own empty lock with nothing cached and checks again. The eTag is not compared, because this instance's own `preCommit` rewrites the master lock, and the read changes neither the cached master eTag nor the seeked offset.
  - **Why the read follows the last read or write that produced the token.** If it follows the new owner's ownership write in `open()`, it sees the new owner, and the zombie is fenced before it can commit. That covers every lock recreated after the new owner's delete, because the new owner deletes only after its ownership write. If it precedes that write, the token is for a version that existed before the new owner held the partition; the new owner's load of the key changes that version before it writes the key, so the zombie's next commit fails, and anything it committed first is adopted by the new owner's take-over. A check before the create would only narrow the window: the zombie could read the master before the new owner opens and create after its delete.
  - **A take-over that loses its race** is judged by what it re-read, because a take-over copies the content of the version it overwrites: a re-read that finds an empty lock (for example one another stale instance recreated) is confirmed after the take-over write. A create whose response was lost is confirmed on the same call's re-read, which finds this instance's own empty lock with nothing cached.
  - **A fenced instance's stray lock** stays in storage, empty and under its old epoch: a fenced partition writes nothing more. The new owner's next load of the key takes it over, confirming ownership first because it is empty; otherwise the new owner's orphan sweep deletes it once it is older than `gcSweepMinAgeSeconds` (default 24 hours). Any other stale instance that loads it in the meantime is checked and fenced.
  - **Cost.** One extra GET of the topic-partition's master lock per empty token cached: per key created (a new key goes from one GET plus one PUT to two GETs plus one PUT, and a key whose lock GC deleted pays it again), per 0-byte blob, per take-over of an empty lock, and per reload of an own empty lock (after an idle eviction before the key's first commit, or after `WriterManager.cleanUp` on a rollback). It comes in bursts after a rebalance, for every key the old owner created but never committed, and after every `cleanUp`, for every key still empty. All of it is on the load path: commits make no extra requests. **`GranularLockOwnershipChecks`** counts these reads.
- **Keys the new owner has not loaded yet** are not taken over, and need not be: a new owner loads a key before it routes any record to it, so its master floor can only pass an offset of that key after the take-over. A commit (or `PendingState` chain) a zombie completes on such a key before then is conditional and durable, and is the commit the new owner would have made itself; the new owner adopts its committed offset when it loads the key and skips the replayed records. No loss, no duplication. A key whose lock the new owner's own GC drain or orphan sweep has since deleted is covered by the ownership check below: a zombie that recreates the lock is fenced before it caches it.
- **A zombie's GC deletes are fenced by the take-over too.** Every granular-lock delete by GC (the drain, the orphan sweep, the batch-mode legacy purge) is conditional on the version it selected (see [Garbage collection](#garbage-collection)). A zombie that queued a key for GC before the rebalance, and has not yet noticed it was replaced, cannot delete that key's lock once the new owner has taken it over: the take-over changed its version, so the store refuses the delete. A lock the new owner has not loaded yet is below the master floor it inherits, so deleting it is safe. This relies on the store honouring the condition on delete (below).
- **Enforced on every read**: a granular or legacy lock with a higher epoch than the held one, or a master lock with a different owner or a higher epoch (read after a failed master write, or by the periodic batch temp sweep), marks the partition **fenced**. A fenced partition loads, caches, recovers and writes nothing more, its GC deletes and sweeps are skipped, and it is never handed the newer owner's eTag. A partition with no held epoch (never opened, or closed) is not this instance's: nothing of it is read, cached or recovered.
- **A fenced task fails on its next `put()`** with a `FatalConnectException`, whatever the error policy, before doing any work. Recovery needs a task restart, which Apache Kafka Connect does not do by itself for a FAILED task: restart it through the Connect REST API (`POST /connectors/<name>/restart?includeTasks=true&onlyFailed=true`), a platform feature such as Strimzi's `autoRestart`, or an operator. Without one the task stays FAILED. A restarted task re-takes ownership above the fencing epoch. A fenced partition that is revoked (`close(partitions)`) is released with the rest of its state and no longer fails the task.
- **Lost write responses**: a master write that landed although its response was lost (e.g. a timeout whose retry then fails its precondition) is detected by the same re-read -- the stored lock carries this instance's `lockUuid` and epoch with a new version -- and that version is adopted instead of being read as fencing.
- **No take-back during `open()`**: when the ownership write in `open()` fails (another instance wrote the master lock between this open's read and its write), the lock is re-read and the write retried only while the lock still carries the epoch this open first read. A write that keeps the epoch, such as the previous owner advancing its floor, does not change who owns the partition. Any other epoch means another instance took the partition over after that read: the open fails with a fatal error, whatever the error policy, writes nothing more and drives no `PendingState`, instead of taking the lock back from the newer owner (which would leave the newer owner fenced and this instance, now the zombie, writing). The same applies to a create on an absent lock: whatever its error, a lost create race (reported as "already exists") or a generic failure such as a timeout or network error, the lock is re-read, so a create that landed with its response lost is adopted, a newer owner's lock fails the open, and a lock still absent is created again while writes are left, as a failed bump on an unchanged lock is retried. A restart re-opens above the newer epoch. A re-read showing this instance's own write (its `lockUuid` and the epoch of any write this open made, landed with its response lost) is adopted with no further write, and a `PendingState` it carries is driven before the open returns. That is not always the last write: a write that failed on the client can land late, after a retry stamped with a later clock went out, and fail that retry. A `lockUuid` alone is not enough, since this instance may have written the lock in an earlier ownership. Every failed create, normal ownership bump and `PendingState` ownership bump is re-read, the last of the `MaxOpenCreateRaceAttempts` (3) included, so a last write that landed with its response lost is adopted and a last write lost to a newer owner fails as above. When that final re-read shows neither (the lock unchanged, or unreadable), the open fails fatally with the last write's error and writes nothing more (an unreadable re-read logs its own error in the WARN): the final re-read costs one GET, never a fourth write. The one ownership write that is not re-read is the repair of a 0-byte master lock: it keeps its existing behaviour and fails the open fatally at once on a write error, which is safe because the restart re-opens from a fresh read. **`MasterLockOpenOwnershipLost`** (JMX) counts the opens failed this way. An open whose *first* read already comes after the newer owner's write cannot tell it from a later legitimate assignment: it takes ownership, the newer owner is fenced on its next master write or lock load and fails, and its restart takes the partition back above both (one extra task restart, no loss or duplication).

Limits:

- **All task instances must run this version** for the guarantee. With mixed versions an older instance neither stamps nor checks the epoch, so fencing between it and a newer one falls back to the previous, eTag-only level. See [Rolling upgrades](#rolling-upgrades) for the window this leaves and when it closes.
- **The batch temp sweep's master check is a guard, not complete fencing of its deletes.** The sweep reads the master lock before it lists aged `.temp-upload` objects, and again (under the partition's commit lock) before each delete chunk, and skips the partition (fencing it) when the lock shows another owner or a newer epoch. A takeover that lands between a chunk's read and its delete is not seen by that delete, which is by path; the age threshold (`gc.sweep.min.age.seconds`) is what keeps a new owner's fresh temps out of that window. Unlike the granular-lock GC deletes, these temp deletes are not conditional on a version.
- **Conditional deletes rely on the store.** AWS S3 honours `If-Match` on `DeleteObject` and the per-object `ETag` of `DeleteObjects`, GCS honours `ifGenerationMatch`, and Azure Data Lake honours `If-Match` on a path delete. An S3-compatible store that silently ignores the condition deletes by path, which is the behaviour before conditional deletes: no regression, and no fence for GC deletes. There is no switch for this. On Azure a 412 is told apart by its error code. A `ConditionNotMet` (or a 412 with no code) is checked against the path's existence, because a missing path under `If-Match` can also answer it: still there is a precondition failure, gone is not found. Any other 412, such as `LeaseIdMissing` for a path under an active lease, says nothing about the version, so it is an ordinary delete failure and the GC retries it.
- **GCS batch deletes skip the SDK retry algorithm and the configured timeouts.** A lock delete on GCS is one `StorageBatch` per chunk. A batch submit is not run under the SDK's retry algorithm, and the connector's configured HTTP timeouts do not apply to its requests. The unconditional `deleteFiles` already batches this way. A delete that fails is reported as failed, and the GC re-enqueues it up to its retry limit.
- **The ownership check relies on read-after-write consistency.** A read that follows a completed write or delete must see it, and a create-if-absent must see a completed delete. AWS S3, GCS and Azure Data Lake Storage Gen2 provide both. S3-compatible endpoints are not covered.
- **Known limitation: S3-compatible stores.** AWS S3 is the supported target. Lock GC relies on the store honouring `If-Match` on a delete, as AWS S3 does. A store that ignores it deletes locks by path, with no zombie protection, as before conditional deletes. A store that rejects it fails every lock GC delete, so obsolete locks accumulate: a storage cost only, with no loss and no duplicates. A store that fails a `DeleteObjects` carrying a per-object `ETag` (s3proxy does) fails every delete under the default `connect.s3.delete.mode=BatchDelete`; `connect.s3.delete.mode=SeparateDelete` sends one `DeleteObject` per lock instead, which on a store that ignores `If-Match` there deletes by path, as before conditional deletes. The temp removal inside `mvFile` (and the Delete of a legacy chain) is unaffected either way: on S3 it is unconditional.
- **Clocks are assumed NTP-synced.** A large one-off forward clock skew on one worker, combined with an older version later clearing the field, can leave a lock stamped far in the future: new owners then read a "newer" epoch on locks still carrying it and fail as fenced until wall time passes the stamped epoch.
- **`GranularLockOwnershipBumps`** (JMX) counts take-overs on load, including one whose write landed with its response lost and was confirmed by the re-read, and **`GranularLockOwnershipBumpRaces`** the take-over writes that failed, of any cause. Bumps rise after each rebalance or restart as keys receive records again. Races include transient write errors, so a steady race rate alone is not proof of overlapping task instances.
- **`GranularLockOwnershipChecks`** (JMX) counts the master-lock reads made to confirm ownership before an empty token is cached (creates, empty take-overs, own-empty reloads and 0-byte blobs). It shows the steady per-new-key cost and the bursts after a rebalance or a rollback clean-up; it never rises on the commit path. A fence from this check counts in `PartitionsFenced`, and its ERROR log names the check and what triggered it ("the ownership check after create of granular lock …").
- **`PartitionsFenced`** (JMX) counts fencing episodes: a partition fenced, re-owned and fenced again counts twice. A rising count with failed tasks usually means a zombie was stopped (a rebalance overlapped a paused or partitioned worker); check the task-failure message, which names the epochs involved, and restart the task. Repeated fencing without overlapping instances points at clock skew (above).

This prevents data duplication at the final output path in all verified scenarios:

- If the zombie completes Phase 1 (upload to temp) but its Phase 2 lock update fails (eTag mismatch because the new task already modified the lock): the data file sits under `.temp-upload/...` and never reaches the final output path. Downstream query engines reading the output directory do not see it.
- If the zombie completed Phases 1-2 (upload + copy + lock update with PendingState) before pausing: the new task reads the lock on startup, sees the PendingState, and resolves it -- completing the copy and recording the committed offset. No duplication.
- If the zombie completed both phases before pausing: the new task already resolved the PendingState. The zombie's subsequent lock update fails due to eTag mismatch. No duplication.

**Residual gap -- orphaned temp files**: When a zombie's Phase 2 lock update fails, the uploaded temp file at `.temp-upload/...` is never cleaned up. No PendingState was recorded (the recording attempt failed), so no future task knows about it. These files accumulate silently. Operators should run a periodic sweep to delete `.temp-upload/` files older than a configurable threshold (e.g. 2x the longest expected task runtime).

### Transient upload errors during commit

When indexing is enabled (`connect.<sink>.exactly.once.enable=true`, the default), every `Writer.commit` builds a two-step chain: `Upload → Copy`. The two steps have fundamentally different recovery semantics depending on where each operation's source data lives, which requires asymmetric error handling in `processPendingOperations`.

#### Why each phase differs

- **Upload (Phase 1)**: The source is the local staging file. No cloud-storage object has been created yet, and no `PendingState` has been recorded in the granular (or master) lock. A transient upload failure leaves the local file intact and on disk. The writer must stay in `Uploading` state so `recommitPending` can retry the upload from the same local file on the next `put()` call.
- **Copy (Phase 2)**: The source is the cloud-resident temp object at `.temp-upload/<uuid>`. The `PendingState` referencing that UUID has already been written to the lock file. If the copy fails, the existing crash-recovery path takes over: `ensureGranularLock` → `resolveAndCacheGranularLock` (PARTITIONBY) or `IndexManagerV2.open` (non-PARTITIONBY) replays the Copy against the cloud-resident temp object.
- **Delete (legacy locks only)**: New chains have no Delete step. Legacy locks only: a failed Delete is NonFatal. It is reached only through recovery, so it fails the task from `open()`, or is retried under RETRY inside `put()`. The same lock is then replayed. No new chain is built and no temp is orphaned (the move has already removed it).

#### Upload error behaviour

`processPendingOperations` matches on both the operation type and the error type. When the head operation is an `UploadOperation` and the result is a transient `UploadFailedError` (staging file intact, cloud I/O error), the error is propagated as `NonFatalCloudSinkError` rather than being escalated to `FatalCloudSinkError`. This keeps the writer in `Uploading` state, prevents `CloudSinkTask.handleErrors` from invoking `WriterManager.cleanUp`, and preserves the local staging file. The next `put()` triggers `WriterManager.recommitPending` → `WriterCommitManager.commitPending` → `Writer.commit`, which re-runs the full chain from the same local file.

If the Upload fails with a `NonExistingFileError` (the local staging file is gone), behaviour is split by the `escalateOnCancel` flag passed to `processPendingOperations`:

- **`escalateOnCancel=true` (live-commit path, `Writer.commit`)**: `escalateLiveCancel` is invoked — a best-effort `fnIndexUpdate(committedOffset, None)` clears any existing `PendingState`, then `Left(FatalCloudSinkError)` is returned. `CloudSinkTask.handleErrors` calls `WriterManager.cleanUp(tp)`, closes the writer, and throws a `FatalConnectException`. All three error policies (`RETRY`, `NOOP`, `THROW`) rethrow `FatalConnectException` unchanged, so the task fails immediately and Connect restarts it. On restart, `IndexManagerV2.open` reads the master lock and seeks the consumer back.
- **`escalateOnCancel=false` (dead-worker recovery, `IndexManagerV2.open`)**: `fnIndexUpdate(committedOffset, None)` clears the `PendingState` and `Right(oldCommittedOffset)` is returned. The writer transitions to `NoWriter(oldCommittedOffset)` gracefully, preserving the committed offset floor. Records are re-delivered from Kafka on the next poll and re-written from scratch.

#### Why escalating Upload failures to fatal loses data

A flush window accumulates records from many `consumer.poll()` calls — all written into the same local staging file. Kafka Connect's `RetriableException` retry contract only replays the **same `sinkRecords` argument** passed to the failing `put()` call — it does not rewind the consumer or replay earlier `put()` calls. This means:

- Batches delivered across polls 1..N-1 are already out of the framework's hands (no reference retained, consumer position advanced).
- The local staging file is the only durable copy of those records.
- If `cleanUp` deletes the local file after escalation, those records cannot be recovered from Kafka without an explicit `context.offset` seek.

A task restart would trigger `IndexManagerV2.open` → `context.offset(tp, committedOffset + 1)` → full consumer seek-back. But a single transient upload failure is not enough to exhaust `RetryErrorPolicy` and trigger a restart: the next `put()` (with only the last batch) succeeds, the retry counter resets, and the connector continues without restarting — leaving the lost records permanently absent from cloud storage.

By keeping Upload failures as `NonFatal`, the writer retains the staging file and `recommitPending` recovers all records on the next `put()`, without a restart and without data loss.

#### Copy and Delete error handling is unchanged

Copy failures (the last step of the chain) still escalate to fatal. This is correct: the data is already at `.temp-upload/<uuid>` in cloud storage and the `PendingState` is recorded in the lock file. The existing crash-recovery path (`ensureGranularLock` → `resolveAndCacheGranularLock` / `IndexManagerV2.open`) can resume the Copy safely. Treating Copy as `NonFatal` would cause `Writer.commit` to regenerate a fresh `tempFileUuid` on retry, orphaning `.temp-upload/<uuid1>` permanently.

Delete failures apply to legacy locks only. A failed Delete is NonFatal. It is reached only through recovery, so it fails the task from `open()`, or is retried under RETRY inside `put()`. The same lock is then replayed. No new chain is built and no temp is orphaned (the move has already removed it). The `case None` branch, which classifies it, is unaffected by this handling.

#### Persistent upload failures

If every retry of the upload fails, each `put()` re-throws `RetriableException` and decrements the `RetryErrorPolicy` budget. On exhaustion the task fails, Connect restarts it, and `IndexManagerV2.open` reads the master lock and seeks the consumer back. The escalation timing changes from "first failure" to "Nth failure"; the restart-and-seek safety net is unchanged.

#### Rebalance while in Uploading state

If a rebalance revokes a partition while its writer is stuck in `Uploading` due to repeated transient upload failures, `WriterManager.close(partitions, Revoke)` → `Writer.close()` deletes the local staging file. However, the master lock `committedOffset` still points to the offset before the failed batch (no successful `preCommit` has advanced it). The new task owner calls `IndexManagerV2.open` → `context.offset(tp, committedOffset + 1)` and the consumer seeks back, re-delivering the lost batch from Kafka.

#### Symmetry across PARTITIONBY and non-PARTITIONBY

The 2-step chain is built by `Writer.commit` whenever indexing is enabled, regardless of whether a `PARTITIONBY` clause is present. In PARTITIONBY mode `fnIndexUpdate = updateForPartitionKey` (granular lock); in non-PARTITIONBY mode `fnIndexUpdate = update` (master lock). The Upload-NonFatal propagation path is identical in both modes.

### Lazy loading and in-memory cache

Granular lock metadata (committed offsets and eTags) is held in an unbounded in-memory cache whose lifecycle is driven entirely by `Writer` objects. This section describes the full lifecycle of that cache.

**Lazy loading on first writer use**

When a `Writer` is created for a new partition key, `WriterManager.createWriter` calls `ensureGranularLock` followed by `getSeekedOffsetForPartitionKey`. Both code paths load an existing lock through `resolveAndCacheGranularLock`, which first applies the ownership-epoch rules (a newer epoch fences; an older one is taken over, see [Ownership epoch](#ownership-epoch)) and then handles `PendingState` identically: if the granular lock file contains a `PendingState` (from a previous crash mid-commit), the pending upload/copy operations (and a Delete in locks from older versions) are resolved via `processPendingOperations` before the resolved offset and eTag are cached. `ensureGranularLock` reads the lock file via `tryOpen` and delegates to `resolveAndCacheGranularLock`, which pattern-matches on the `PendingState` field. If the file does not exist (`FileNotFoundError`), `ensureGranularLock` creates an empty lock file. Before an empty lock's token (created, taken over, reloaded or 0-byte) is cached, one read of the master lock confirms that this instance still owns the partition (see [Ownership epoch](#ownership-epoch)). On a cache miss, `getSeekedOffsetForPartitionKey` falls through to `loadGranularLock`, which performs the same `PendingState` resolution. In practice, `ensureGranularLock` populates the cache on its first read, so `getSeekedOffsetForPartitionKey` is a cache hit and `loadGranularLock` is not invoked.

Reads triggered by lazy loading are logged at INFO level so operators can observe which partition keys are being initialised.

**Why PendingState must be resolved before caching**

A `PendingState` in a granular lock file means the previous task instance crashed mid-commit -- between phases of the two-phase Upload → Copy protocol (see "Zombie task and temp-upload fencing"). The lock file records which operations were still in flight at the time of the crash. When `ensureGranularLock`, `resolveAndCacheGranularLock`, or `loadGranularLock` encounters a `PendingState`, it must resolve the pending operations (complete them or roll them back) **before** caching the offset and eTag. Resolution cannot be deferred for two reasons:

1. **Offset indeterminacy.** The `committedOffset` stored alongside a `PendingState` reflects the state *before* the interrupted commit, not the final truth. If the pending operations complete successfully (e.g. the staged file still exists and is copied to the final path), the true committed offset advances to `pendingOffset`. If they are cancelled (e.g. the staging file no longer exists after the crash), the offset stays at `committedOffset`. The writer's `shouldSkip` logic needs the *resolved* offset to correctly deduplicate records on replay. Caching the pre-resolution value would cause duplication (offset too low → already-committed records are not skipped and are re-written) or data loss (offset too high after a stale cache hit → uncommitted records are skipped because the writer believes they were already committed).

2. **eTag staleness.** `processPendingOperations` writes an updated lock file at each step -- recording the remaining operations list after each completed phase, or clearing the `PendingState` entirely once all operations are done or cancelled. Each of these writes advances the eTag in cloud storage. If the pre-resolution eTag were cached and a writer proceeded to its next commit, the conditional write would fail with an eTag mismatch because the stored eTag no longer matches the lock file. Worse, deferring resolution to a different code path while the writer holds the stale eTag would silently break the zombie-fencing invariant: the writer could never successfully update its lock file, and re-reading the eTag from storage is explicitly forbidden to prevent zombie tasks from stealing fencing tokens (see "Zombie task and temp-upload fencing").

On resolution failure, the cache entry is removed (`granularCache.remove`) so that a subsequent access retries the load-and-resolve sequence cleanly from storage rather than operating on a partially resolved state.

**Unbounded cache, bounded by writer lifecycle**

The granular lock cache is an unbounded `java.util.concurrent.ConcurrentHashMap`. It does **not** perform automatic LRU eviction. Instead, entries are added when writers are created and removed by `cleanUpObsoleteLocks` (GC enqueue phase), `evictAllGranularLocks` (shutdown / rebalance / fatal-error rollback), or explicit `evictGranularLock` calls. `ConcurrentHashMap` is required because the background GC thread reads the cache (`containsKey`) to check whether a scheduled-for-deletion key has been reclaimed by a new writer (see "Drain phase" under "Garbage collection"). All mutating access occurs on the single Kafka Connect task thread.

This design eliminates a previous failure mode: with a bounded `LinkedHashMap` and automatic `removeEldestEntry` eviction, the cache could silently evict an entry for an active writer that still needed its eTag for the next conditional commit. On next flush, `updateForPartitionKey` would detect the missing eTag and raise a `FatalCloudSinkError` -- crashing a healthy task simply because the active working set temporarily exceeded the cache cap. Removing automatic eviction means the cache grows without bound when all writers are actively writing, which is the correct behaviour: every active writer needs its eTag in memory.

In practice, eager eviction on idle writer removal means the steady-state cache size is bounded by the number of concurrently active writers (those in `Writing` or `Uploading` state), not by the total number of unique partition keys ever observed.

If a writer's cache entry is missing at commit time (which can only happen due to a bug or a zombie task whose cache was explicitly evicted), `updateForPartitionKey` raises a `FatalCloudSinkError`. This is intentional: re-reading the eTag from storage would defeat the zombie-task fencing mechanism (see "Zombie task and temp-upload fencing").

**Writer-lifecycle eviction**

Cache entries are explicitly evicted at these lifecycle boundaries:

- `Writer.close()`: does **not** evict the granular cache entry. The entry is deliberately left in the cache so that `cleanUpObsoleteLocks` can detect it as obsolete on the next `preCommit` cycle. If a new writer is created for the same partition key before `preCommit`, `ensureGranularLock` finds a cache hit and reuses the valid eTag without a storage read.
- **Idle writer eviction** (`evictIdleWritersIfNeeded`): evicts the granular cache entry immediately when the writer is removed from the `writers` map. Eviction is scoped to the same `TopicPartition` as the newly created writer, so idle writers for other partitions are unaffected. This bounds the cache size to O(active writers per partition). The lock file in cloud storage is untouched -- it becomes an orphan for the periodic sweep or is re-read from storage if a new writer is later created for the same key via `ensureGranularLock`.
- `WriterManager.cleanUp(topicPartition)`: evicts all granular lock entries for the partition via `evictAllGranularLocks`, but deliberately does **not** call `clearTopicPartitionState` -- the partition is still owned by this task (this is the `CloudSinkTask.rollback` path after a `FatalCloudSinkError`, not a rebalance), so the master-lock eTag and `seekedOffsets` entry in `IndexManagerV2` must be preserved for the next `preCommit` cycle.
- `WriterManager.close(partitions, reason)` (from `CloudSinkTask.close(partitions)`): evicts all granular lock entries of exactly the closed partitions (via `evictAllGranularLocks`); a retained partition's entries are untouched.
- `WriterManager.close()` / `closeForStop()` (task stop): evicts all granular lock entries for every topic-partition with a writer, and bulk-clears every partition's offset state.
- `IndexManager.closePartitions(partitions)` (from `CloudSinkTask.close(partitions)`, on a revoke or before stop): evicts every granular lock entry of exactly the closed partitions, together with the rest of their partition state.
- `cleanUpObsoleteLocks`: removes entries from the cache when enqueuing them for GC (during `preCommit`).

Lock files in cloud storage are **not** affected by cache eviction -- they remain until `cleanUpObsoleteLocks` enqueues them for deletion and the background GC drain deletes them.

**Re-loading after eviction**

If a new writer is later created for the same partition key -- e.g. after idle-writer eviction or after a rebalance hands the partition back to this task -- `ensureGranularLock` checks the cache first. After idle-writer eviction the cache entry has been evicted, so this is always a cache miss: `ensureGranularLock` re-reads the lock file from storage via `tryOpen`, resolves any `PendingState`, and re-populates the cache. If `ensureGranularLock` finds a cache miss, `getSeekedOffsetForPartitionKey` would also re-read via `loadGranularLock`, but in practice the preceding `ensureGranularLock` call always populates the cache first. These are the **only** code paths that read eTags from storage; when the lock they load is empty, they also read the master lock once to confirm ownership before caching it, which changes no cached master eTag. The commit path (`updateForPartitionKey`) does **not** re-read on cache miss; instead it raises a `FatalCloudSinkError` to preserve the zombie-fencing invariant (see "Zombie task and temp-upload fencing").

### Idle writer eviction

Without eviction, the `writers` map in `WriterManager` grows without bound. Writers in `NoWriter` state (committed, no buffered data) are never removed unless the task shuts down or a rebalance occurs. With high-cardinality `PARTITIONBY` (e.g. 5-minute time buckets over 1000 Kafka partitions), the map would accumulate ~105k entries per partition per year, leading to unbounded heap growth, `O(total writers)` scan costs at every `preCommit`, and neutered GC (idle writers would still count as "active", preventing their lock files from being cleaned up).

**How it works**

Whenever a new writer is created, `WriterManager` eagerly evicts all idle writers (those in `NoWriter` state) **for the same `TopicPartition`** from the map. This keeps each partition's writer set lean -- only active writers (buffering or uploading data) and the just-created writer remain for that partition. Idle writers for other partitions are not disturbed, avoiding unnecessary cloud storage GETs to re-read granular locks when data next arrives for those partitions. Creating a writer is cheap (typically a granular cache hit, or one cloud GET on a miss), and closing an idle writer is essentially a no-op (it holds no buffered data or open file handles).

The eviction sweep:

1. Iterates the writers map looking for idle writers (`NoWriter` state) belonging to the same `TopicPartition` as the new writer, excluding the just-created writer itself.
2. Each idle writer's `close()` is called.
3. The writer is removed from the map.
4. The granular cache entry is evicted immediately via `evictGranularLock`. The lock file in cloud storage is untouched -- it becomes an orphan for the periodic sweep (or is re-read from storage if a new writer is later created for the same key).

Only `NoWriter`-state writers are evictable. Writers in `Writing` or `Uploading` state hold buffered or in-flight data and are never evicted. The just-created writer is excluded from eviction candidates because it starts in `NoWriter` state and would otherwise be immediately evicted.

**Interaction with GC**

`activePartitionKeys` -- the set of partition keys protected from GC -- includes **all** writers currently in the `writers` map, regardless of state. Because idle writers for the same `TopicPartition` are eagerly evicted, their partition keys leave `activePartitionKeys` promptly, making their lock files eligible for GC on the very next `preCommit` cycle.

Once a writer is evicted from the map, its `close()` is called and the granular cache entry is evicted immediately. The lock file in cloud storage is **not** deleted at this point -- it becomes an orphan. The periodic orphan sweep (see "Orphaned lock sweep") discovers and deletes these files on its next cycle. If a new writer is created for the same partition key before the sweep runs, `ensureGranularLock` re-reads the lock from storage and re-populates the cache, so the file is preserved.

**Interaction with exactly-once guarantees**

Idle writer eviction does not compromise exactly-once semantics, provided the `globalSafeOffset` monotonicity invariant holds:

- **No data loss**: Evicted writers are in `NoWriter` state -- they have no buffered data. The master lock accurately reflects all committed data.
- **No duplication**: When active writers still hold buffered data, `calculatedSafeOffset` equals `min(firstBufferedOffset)` across those writers. Because only `NoWriter`-state writers are evictable, eviction cannot change `firstBufferedOffset` values; the safe offset depends solely on active, buffered writers and is unaffected by eviction. When all writers are idle (no buffered data), `calculatedSafeOffset` falls back to `max(committedOffsets) + 1`. Evicting writers with high committed offsets would cause this value to drop, but the `safeOffsetHighWatermarks` map in `WriterManager` prevents regression: the reported offset is always `max(calculated, previousHighWatermark)`, so the master lock never moves backwards. When a new writer is created for a previously evicted partition key, it reads the granular lock from storage (if it still exists) or falls back to the non-regressed master lock offset. In either case, `shouldSkip` correctly deduplicates already-committed records.
- **Fencing preserved**: The evicted writer is in `NoWriter` state and will never call `updateForPartitionKey`, so the eTag in the evicted cache entry is unreachable -- evicting it has no effect on fencing. If a zombie task tries to commit using a stale eTag, the cloud storage conditional write fails and `updateForPartitionKey` raises a `FatalCloudSinkError` as intended. The zombie-fencing invariant depends on eTags held by *active* writers, not evicted idle ones.

---

## Partition-batch commit mode (`commit.mode=batch`)

The default **granular** mode commits each PARTITIONBY writer independently against its own granular lock, and its no-duplication proof assumes the partition key is a deterministic function of the record. **Batch** mode is an opt-in alternative that commits every open writer on a Kafka topic-partition together through a single master-lock CAS and deduplicates against a topic-partition-level floor, so exactly-once no longer depends on key determinism. Enable it with `connect.<prefix>.exactly.once.commit.mode=batch`.

### When to use it

Use batch mode when the PARTITIONBY key is **not** a deterministic function of the record — most commonly a wall-clock SMT (`Instant.now()`, `LocalDate.now()`) — or for any deployment that prefers routing-independence over per-key file cadence. The trade-off is file cadence: batch mode writes **one file per open writer per flush** (all writers on the partition flush together), rather than letting each key flush on its own schedule.

### Protocol

```mermaid
sequenceDiagram
    participant WCM as WriterCommitManager.commitBatch
    participant W as non-idle Writers on TP
    participant POP as PendingOperationsProcessors
    participant IM as IndexManagerV2 master lock
    participant S as Storage
    Note over WCM: holds the partition's BatchCommitLocks lock from here to finalizeCommit (LC-349)
    WCM->>W: stage(batchUuid) each (no-op if Staged for this batchUuid; re-stage if Staged by an earlier attempt)
    W->>S: upload to .temp-upload/connector/topic/partition/batchUuid/finalPath
    Note over WCM: any Left -> return BatchCloudSinkError, no CAS, all writers keep state and staging files
    WCM->>IM: update(tp, seekedOffset(tp), Some(PendingState(P, [Copy_1..Copy_N])))
    Note over IM: eTag CAS = the single commit point. Left -> Fatal
    WCM->>POP: processPendingOperations(tp, seekedOffset(tp), pending, indexManager.update, escalateOnCancel = true)
    POP->>S: mvFile per Copy (moves the object, no separate delete), then update(remaining) per op; last Copy -> update(Some(P), None)
    WCM->>W: finalizeCommit(P) on every staged writer
```

The single master-lock CAS (`indexManager.update(tp, committed, Some(pending))`) is the **only commit point**. Everything before it is retryable with no durable trace; everything after it is recoverable from what the CAS recorded. The chain is `[Copy x N]` only, by design:

- **No `UploadOperation`** in the chain: `updateEtag` would overwrite every per-file eTag with the last upload's, corrupting the recorded copies. Uploads happen earlier, in `stage()`.
- **No `DeleteOperation`** in the chain: a Delete mid-chain is a place where a failure would be Fatal and would block rollback recovery. There is no post-commit temp delete step either: every `CopyOperation` runs via `mvFile`, which **moves** the object on all three backends (S3/GCS copy+delete-source, ADLS rename) — by the time the chain returns `Right`, every temp this batch staged is already gone. An undeleted temp from a *failed* chain is reaped by the orphan sweep.
- **A tail `Copy` failure is `Fatal`**, exactly like a mid-chain failure: the data is durable at `.temp-upload/<uuid>` and the lock's `PendingState` still references it, so a restart (`IndexManagerV2.open`) resumes the chain. (A `Delete` in the same tail position stays `NonFatal` — it is hygiene-only, the data already landed via its preceding `Copy`.)

Pinned by [`WriterCommitManagerBatchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerBatchTest.scala).

### Dedup floor

The batch dedup floor for record `(tp, K, N)` is `N <= max(masterW(tp), maxBuffered(tp))` — **routing-independent and deliberately master-only**:

- `masterW(tp)` — the master lock's committed offset (the durable floor).
- `maxBuffered(tp)` — the highest offset this task has buffered for the TP across every key in the current episode; it covers held-but-not-yet-durable records that the master lock cannot know about. Reset on `close`/`cleanUp`.

It does **not** consult a per-key granular lock, even during a granular → batch migration (see [Switching modes](#switching-modes)): a replayed record is not guaranteed to route back to the key that originally handled it, and consulting a stale per-key lock for dedup would silently drop a record whose key changed — reintroducing the exact bug batch mode exists to fix. The migration therefore accepts a bounded, one-time duplicate window instead.

The `maxBuffered` component is what makes in-process re-delivery safe under a key rotation: if key `A` buffers 100..102 and then the SMT rotates to key `C` before Connect re-delivers 100..102, the floor skips them under `C` instead of re-buffering them. Pinned by [`WriterManagerBatchFloorTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerBatchFloorTest.scala).

### `preCommit` in batch mode

`preCommit` returns the same `globalSafeOffset` barrier as granular mode — `min(firstBufferedOffset)` across all active writers, which includes `Staged` writers — but is a **pure read**: it never writes the master lock and never runs granular-lock GC. The durable floor advances *only* through a completed `commitBatch` CAS. Pinned by [`WriterManagerPreCommitTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterManagerPreCommitTest.scala) and [`MasterLockFrequencyTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/MasterLockFrequencyTest.scala) (batch `preCommit`/`cleanUp`/`close` never write the master lock).

### Master-lock bump at `open()` (both modes)

`open()` on an existing pending-free lock now rewrites it via an eTag CAS, keeping the `committedOffset` and clearing `pendingState`, only changing the eTag and owner. This fences any task holding the previous master eTag at **ownership change** rather than at the new owner's first commit. It applies in both granular and batch modes. The bump shares the bounded write budget (`MaxOpenCreateRaceAttempts`) with the create path (a lost create race or any other failed create): a single lost race re-reads and retries rather than failing `open()`, and only fails fatally once the budget is exhausted and the re-read after the last write shows neither this instance's landed write nor a newer owner. When `open()` instead finds an existing `PendingState`, the bump happens **first** (an owner-only rewrite of the still-pending lock), *then* the chain is driven with the new eTag — otherwise a zombie racing the same chain could win its first step before the fence moved. Pinned by [`IndexManagerV2Test`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2Test.scala).

### Failure handling

Error classification in batch mode drives `handleErrors` exactly as the existing per-error rules do:

| Failure | Classification | Writer state after | Recovery | Data outcome |
|---|---|---|---|---|
| `stage()` upload transient (`UploadFailedError`) | `NonFatal`, `rollBack = false` | failed writer `Uploading`, staged ones `Staged`, staging kept | `recommitPending` re-drives the batch under a new `batchUuid`; every writer re-uploads, including already-`Staged` ones (see [LC-349](#batch-temps-retries-and-the-orphan-sweep-lc-349)) | no loss  |
| `stage()` `NonExistingFileError` (staging gone) | `Fatal`, `rollBack = true` | `Uploading` until `cleanUp` | restart replays from master | no loss  |
| `complete()` IOException | `Fatal` | — | restart from master | no loss  |
| CAS `update` failure | `Fatal` | `Staged`; temps kept, staging deleted by cleanUp | restart replays from master, temps become sweep candidates | no loss  |
| mid-chain `Copy` failure | `Fatal` | `Staged` | restart resumes from the recorded remaining ops | one object per path  |
| last `Copy` failure | `Fatal` | `Staged` | restart (`IndexManagerV2.open`) resumes the chain without re-uploading | one object per path  |
| lock update after a successful `Copy` | `Fatal` | discarded by `cleanUp` | restart resumes from the last persisted remaining ops; a landed copy is an idempotent no-op | one object per path  |

### Zombie safety

The docs' existing zombie guarantees hold in batch mode, by the master-eTag CAS refreshed at `open()` and after each chain step:

- **Pre-CAS zombie**: a zombie that staged temps but is fenced at the CAS writes nothing to a final path; its temps are orphans bounded by the sweep.
- **CAS-then-crash**: a zombie that CAS'd and copied some files leaves a resumable `PendingState`; the new owner completes it, and the zombie's resumed `mvFile`s are idempotent no-ops while its next `update` is fenced. One object per path, no duplication.
- **Rollback (batch → granular)**: the granular owner's open fences the batch zombie's CAS.
- **Master-level fence**: the ownership bump at `open()` is mode-independent, so a granular zombie is fenced at a batch owner's open the same way a batch zombie is fenced at a granular owner's open — pinned at the `IndexManagerV2` level by the fencing tests.
- **Orphan temps**: up to N temps per fenced or rebalanced batch, reaped by the at-`open()` sweep and, if `gc.sweep.enabled`, an equivalent periodic sweep. A zombie's sweep cannot delete the new owner's temps: every delete chunk is fenced on the master lock's owner (see [Batch temps, retries and the orphan sweep (LC-349)](#batch-temps-retries-and-the-orphan-sweep-lc-349)).

### Batch temps, retries and the orphan sweep (LC-349)

This section applies only when exactly-once (indexing) is on and `commit.mode=batch`. With indexing off, a single upload writes directly to the final path, so there are no temps, no master lock and no sweep, and none of this applies. With indexing on, in either mode, bytes never go directly to a final path.

**The moving parts.** A batch commit (`WriterCommitManager.commitBatch(tp)`) has these steps:

1. It picks a fresh random `batchUuid`.
2. It runs `stage(batchUuid)` on every non-idle writer, one after another. Each call uploads the writer's local staging file to `.temp-upload/<connector>/<topic>/<partition>/<batchUuid>/<finalPath>`, and the writer becomes `Staged`. The local file is kept until the batch is finalised.
3. Only if every stage succeeded, it CASes the master lock with a `PendingState` of `Copy` operations, one per temp. That CAS is the only commit point. Before it, nothing durable references the temps.
4. It runs the copy chain. Each `mvFile` moves one temp to its final path, and the lock is rewritten with the remaining copies after each one.
5. It finalises the writers.

The **orphan sweep** (`IndexManagerV2.sweepBatchTemps`) cleans up temps that a failed attempt left behind:

1. It reads the master lock to learn which temps the `PendingState` still references.
2. It LISTs the partition's temp prefix.
3. It deletes, in chunks of `gc.batch.size` (at most 1000 on S3 with batch delete, see the upgrade note under the batch-mode keys), every listed temp that is older than `gc.sweep.min.age.seconds` and not referenced.

It runs at the end of every `open()`. When `gc.sweep.enabled` is set (the default), it also runs every `gc.sweep.interval.seconds` on its own thread. The temp prefix is shared by every instance of the connector, because it is keyed by the connector name, not by the task.

#### Bug A: a retry trusted a temp the sweep had deleted

1. A batch stages writer A, then B's upload fails with a transient error. A is `Staged` and its temp exists, but nothing references it, because no CAS happened.
2. The sweep runs, sees A's temp as an aged, unreferenced orphan, and deletes it.
3. The retry (`recommitPending` → `commitBatch`) calls `stage()` again. On a writer that was already `Staged` this used to be a no-op, so A kept its old temp path.
4. The CAS records a `Copy` whose source is gone and whose destination was never written. `mvFile` fails with "both missing" on S3, GCS and Azure alike, which is Fatal.
5. Every restart's `open()` replays the same `PendingState` and fails the same way. The task is stuck until someone repairs it by hand (see the [runbook](#field-repair-runbook-stuck-batch-task-lc-349)).

When users can hit it:

| `error.policy` | Affected? |
|---|---|
| THROW (default) | No. The stage failure fails the task, the restart discards the `Staged` writers, and the records are re-delivered from Kafka. |
| RETRY | Only when the sweep age is lowered, or when `max.retries × retry.interval` exceeds it. |
| NOOP | Yes, with defaults, if one file's upload keeps failing for longer than the sweep age (24 h by default). |

A transient `stage()` upload failure is now unswallowable (`RetriableIntegrityException`), so under NOOP it fails the task like THROW instead of being logged and skipped. Before, NOOP also dropped the records of the `put()` whose `recommitPending` hit the failure, and the next batch commit advanced the floor past them. RETRY and THROW behave as before.

#### Bug B: the sweep raced a live commit

- **Before the CAS.** A temp that has just been staged is referenced by nothing until the CAS. If later writers take long enough to upload, it ages past the minimum age and the sweep deletes it. Clock skew and coarse `lastModified` timestamps make this more likely.
- **Across the CAS.** A sweep reads the master lock, then a commit's CAS references a temp, then the sweep deletes that temp, because its earlier read did not reference it.

Either way the copy chain later moves a missing source, which is Fatal and replayed by every `open()`, as in Bug A. With the default 24 h minimum age this needs a day-long commit or a day of clock skew. With a low tuned value it is realistic.

#### Bug C: stale and zombie sweeps

Because the temp prefix is shared, a sweep that no longer owns the partition can delete the current owner's temps:

- a sweep thread that outlives `close()`, which waits only 5 s for it;
- a sweep already mid-pass during a rebalance, because `acceptingWork` is checked once per tick, not once per partition;
- a zombie task on another worker that still thinks it owns the partition.

Before LC-349 only the minimum age protected those temps.

#### The fix

**Re-stage (Bug A).** `stage(batchUuid)` on a writer that is `Staged` for a *different* batch id uploads its kept local file again under the new id, before the CAS ([`Writer.stage` / `Writer.restage`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/Writer.scala)). The same batch id is still a no-op.

- The destination is frozen. The re-stage reuses the recorded `(bucket, finalPath)`, offsets and record count, and never calls the namer again, because a custom `FileNamerFactory` may answer differently on a second call.
- There is no HEAD check on the old temp. It would race the sweep, and re-uploading is correct whether the old temp exists or not.
- If the re-upload fails, the writer stays in its old `Staged` state, and the next attempt re-stages again.
- The old temp becomes an ordinary orphan for the sweep.

**M′: deletes are serialised with commits, per partition (Bug B).** One `BatchCommitLocks` instance, built in `WriterManagerCreator`, is shared by the commit manager and the index manager. It holds one fair `ReentrantLock` per topic-partition. Entries are created on first use and never removed, so a revoke and reassign cannot hand a commit a different lock from the one an old sweep is holding ([`BatchCommitLocks.scala`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchCommitLocks.scala)).

- **The commit holds the lock** for the whole of stage → CAS → copy chain → finalise ([`WriterCommitManager.commitBatch`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManager.scala)).
- **The sweep reads and lists outside the lock.** The first master read, the LIST and the age/reference filter run without it, as before.
- **Each delete chunk runs under the lock**, after a fresh read ([`IndexManagerV2.sweepOrphansUnder` / `deleteChunkUnderCommitLock`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2.scala)):
  1. take the partition lock with `lockInterruptibly()`;
  2. check that this instance still holds the partition (the owned-partitions set, below);
  3. read the master lock again, fresh;
  4. apply the owner fence (below);
  5. drop every chunk entry that the fresh read references;
  6. call `deleteFiles` on the rest;
  7. release the lock.

  If a check fails, the pass stops for that partition.
- **Why this is safe.** While the sweep holds the lock, no commit is in flight on that partition. So a temp that was listed earlier is in one of these states:
  - from a commit that finished: it has already been moved, and deleting a missing key does nothing;
  - from a commit that failed before its CAS: a true orphan, because the retry re-stages under a new id;
  - from a commit that failed after its CAS: the fresh read references it, so it is dropped from the chunk.

  Temps uploaded after the LIST are not in the listing.
- **A commit waits at most one master GET plus one `deleteFiles` chunk** of up to `gc.batch.size` keys, never a whole sweep pass. That chunk is one `DeleteObjects` of at most 1000 keys on S3 with batch delete, `ceil(n / 100)` batch requests on GCS, and `n` requests on Azure and on S3 with separate deletes. Each of those two calls includes the storage SDK's own retry and timeout budget, and the wait counts towards `put()` time and therefore towards `max.poll.interval.ms`. The lock is fair, so a commit that queues while a chunk runs gets the lock before the sweep's next chunk.
- The lock is only ever taken and released inside one synchronous block, never across an `IO` boundary.

**The owner fence (Bug C).** A chunk is deleted only if the fresh master lock's `owner` equals this instance's `lockOwner` (`ConnectorTaskId.lockUuid`, a random id per task instance) and its ownership epoch is not newer than the one this instance holds. `open()` always rewrites the owner to its own id and takes a new epoch (see [Master-lock bump at `open()`](#master-lock-bump-at-open-both-modes)), so a stale or zombie instance's sweep sees another owner. The same check runs on the pre-LIST master read. Either read that fails it marks the partition fenced (the task fails on its next `put()`), logs the WARN `lock owned by another instance; batch temp sweep skipped` and deletes nothing for that partition. A partition with no held epoch is skipped too.

**The owned-partitions signal.** `IndexManagerV2` keeps a concurrent `ownedPartitions` set, and the per-chunk check is `ownedPartitions.contains(tp)`. The same check applies to the `open()` sweep and to the periodic sweep. `sweepBatchTemps` also checks it before the pre-LIST master read, so a partition already released costs no I/O; the per-chunk check still covers a release that lands mid-pass.

- `open(tp)` adds the partition at its very start, before recovery and before the `open()` sweep ([`IndexManagerV2.open`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/IndexManagerV2.scala)).
- It is removed as the first step of `IndexManager.closePartitions(tps)`, which `CloudSinkTask.close(partitions)` calls with exactly the revoked partitions, in a `finally` after their writers are closed ([`CloudSinkTask.close`](../kafka-connect-cloud-common/src/main/scala/io/lenses/streamreactor/connect/cloud/common/sink/CloudSinkTask.scala)). This is the only removal path for a revoke: `open()` never infers one. Until it runs, a pass already under way can still reap true orphans of those partitions, under the commit lock and the owner fence, which is safe while this instance still owns their master locks.
- It is also removed by `IndexManagerV2.clearTopicPartitionState`, which runs for the rollback of a failed `open()`.
- `close()` clears the whole set first, before it waits for the sweep thread (`IndexManagerV2.close`). A sweep that outlives the 5 s wait therefore deletes nothing more.
- The scheduler's existing `if (acceptingWork)` gate on each periodic tick is unchanged (`IndexManagerV2.startExecutors`).

A direct signal is needed because neither existing flag means "this task holds the partition now": `seekedOffsets` means "has a committed master offset", and `acceptingWork` is task-wide and false throughout `open()`.

**A missing or 0-byte master lock on the fresh read still deletes the chunk**, as the sweep did before LC-349. There is no owner to compare, and an unreferenced temp is a true orphan:

- temp paths are unique per attempt, because they contain a random batch id;
- an in-flight commit on this partition would be holding the lock the sweep now holds;
- no other process can commit, and so reference a temp, without writing the master lock.

Every other read error fails closed: the pass stops for that partition with a WARN, and the next sweep retries.

**Interrupts on shutdown.** `close()` calls `shutdownNow()` on the sweep executor, which interrupts the sweep thread.

- A sweep waiting for a partition lock behind a commit gets an `InterruptedException`. It issues no delete for that chunk, restores the interrupt flag and stops the pass.
- `sweepAllBatchTemps` then visits no further partitions.
- The commit side takes the lock with an uninterruptible `lock()`, so shutdown never aborts a commit half-way through acquiring it.

**Known pre-existing gap.** The periodic sweep only visits partitions in `seekedOffsets`, meaning partitions with a committed master offset. A partition that has never committed has its orphans reaped only at `open()`. This is documented, not changed.

**Cooperative-assignor note.** `open()` does not prune: under an incremental cooperative rebalance it receives only the newly added partitions, and the partitions the task keeps stay in `ownedPartitions` and keep being swept. Only `close(partitions)` removes a partition (see [Rebalance (partition reassignment)](#rebalance-partition-reassignment) above).

**Cost.**

- One extra upload per already-staged file on each retry of a partially staged batch.
- The old temps become orphans until the sweep reaps them.
- One extra master GET per delete chunk.
- A commit can wait for one delete chunk.

Pinned by [`WriterStageTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterStageTest.scala), [`WriterCommitManagerBatchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/writer/WriterCommitManagerBatchTest.scala), [`BatchCommitLocksTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchCommitLocksTest.scala), [`BatchTempSweepTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchTempSweepTest.scala) and the S3 IT [`S3BatchRestageAfterSweepTest`](../kafka-connect-aws-s3/src/it/scala/io/lenses/streamreactor/connect/aws/s3/sink/S3BatchRestageAfterSweepTest.scala).

### Field-repair runbook: stuck batch task (LC-349)

Use this for a batch-mode task stuck by Bug A on a version without the fix, or by any other cause that left a `PendingState` pointing at temps that no longer exist. The connector does not repair this automatically.

1. **Recognise the stuck task.** Every start fails in `open()` with a `FileMoveError` whose message reads `Source <bucket>/<temp> and destination <bucket>/<final> both missing`. S3 and GCS also log `mvFile: both source (...) and destination (...) are missing; cannot complete move`. The partition's master lock is at `<indexes-dir>/<connector>/.locks/Topic(<topic>)/<partition>.lock` (see [Lock file layout](#lock-file-layout)). On disk the topic segment is written literally as `Topic(<topic>)`, for example `.locks/Topic(orders)/3.lock`, and batch temps live under `.temp-upload/<connector>/Topic(<topic>)/<partition>/`. The lock has a `pendingState` whose `CopyOperation` sources under `.temp-upload/` are absent from the bucket.
2. **Stop the connector**, and confirm every task is stopped. Then back up the master lock and every final object the `PendingState` names that already exists.
3. **Inventory what already landed.** The remaining `PendingState` lists only the copies not yet done: earlier copies in the chain already moved their files and were removed from the list. Use the final paths and the offset range, from the lock's `committedOffset` (the floor) to `pendingOffset`, to work out which files of the batch exist.
4. **Confirm that Kafka still retains** the records from the committed floor (`committedOffset + 1`) onwards for that partition. If it does not, go to step 6.
5. **Clear the `PendingState` without advancing the committed offset.** Rewrite the master lock with the same `owner`, `committedOffset` and `epoch`, and with no `pendingState`. Never set `committedOffset` to `pendingOffset`: that would skip records whose files never landed. Start the connector. It re-consumes from the floor and writes the batch again.
6. **If replay is impossible** because the records have aged out of Kafka, escalate. Do not clear the lock: the records in the gap cannot be rewritten.
7. **Caveats.**
   - Duplicates are possible: a file that already landed before the failure is written again by the replay, usually under a new name.
   - On GCS, a copy to an existing destination carries a generation-match precondition, and a replayed file may replace an existing object.
   - Under wall-clock PARTITIONBY keys, replayed records may land in different files or partitions from the first attempt.

### Switching modes

Switching modes requires the connector to be **stopped first**: stop the connector, confirm every task is STOPPED, change `commit.mode`, start. This bounds mixed-mode zombies to hung JVMs — the same residual class the current design already carries.

- **Granular → Batch.** The new owner bumps the master lock (fencing anyone holding the old master eTag), then fences (eTag-bumps or resolves any in-flight chain on) every legacy granular lock left by the previous deployment. Because the dedup floor is master-only (see [Dedup floor](#dedup-floor)), fencing is decoupled from deduplication: once every legacy lock on the TP has been fenced, they are **purged immediately** — nothing waits for a batch watermark. A LIST failure, or a single lock that cannot be fenced (e.g. still racing a live granular zombie), is logged and retried on the next `open()`; it does not fail `open()`, because correctness no longer depends on it. **Trade-off**: every record in `(masterAtSwitch, maxLegacyLockAtSwitch]` is re-written (a bounded, one-time duplicate), never lost, regardless of which key it now routes to. Operationally, flushing and idling the connector before stopping it (so the granular master lock reaches `max(every key's lock)` before the switch) closes this window to zero. Pinned by [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala).
- **Batch → Granular (rollback).** Old code seeks to the master `W`. Nothing above `W` is at a final path; everything at or below is. A pending `[Copy x N]` chain is completed by the existing `processPendingOperations` unchanged (a Copy returns no eTag so `updateEtag` is a no-op; the last Copy sets `committedOffset = P`). With the `createWriter` `max` hardening (floors at `max(granularOffset, masterOffset)`), a stale legacy lock `L < W` cannot re-write record `W`. Pinned by [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala).
### Known residuals

Batch mode does **not** fix, and explicitly documents, the following (see also [What we explicitly do not test](datalake-sink-test-coverage.md)):

- **Misplacement** under wall-clock keys for batches that never reached the CAS: records buffered under one wall-clock key and replayed under another still land in the later bucket. Batch mode removes *loss*, not *misplacement*.
- **Migration duplicate window**: every record in `(masterAtSwitch, maxLegacyLockAtSwitch]` is re-written once during a granular → batch migration (see [Switching modes](#switching-modes)). Avoidable operationally by flushing and idling the connector before the switch.
- **Non-atomic visibility** of a batch's N files: the N copies are applied sequentially, so a reader can observe a partially-visible batch between the first and last copy.
- **Up to N orphan temps** per failed attempt (a fenced, rebalanced or partially staged batch; a retry also orphans each re-staged writer's old temp). They are reaped once unreferenced and older than `gc.sweep.min.age.seconds`: at every `open()`, and every `gc.sweep.interval.seconds` when `gc.sweep.enabled` is set (the default). A sweep deletes only for partitions this instance holds and only while the master lock names this instance as owner. The periodic pass visits only partitions with a committed master offset, so a partition that never committed is reaped only at `open()` (see [Batch temps, retries and the orphan sweep (LC-349)](#batch-temps-retries-and-the-orphan-sweep-lc-349)).
- **Granular-mode zombie committing under a key the new owner's snapshot did not fence**: a brand-new key created after the snapshot, or any key when the snapshot's LIST or that key's fence failed (the snapshot is retried on the next `open()`). Mitigated by the stop-first switch procedure.
- **Legacy-lock purge is conditional**: each legacy lock is deleted only at the version this task's fencing left it at, and only while the master lock still shows this task's own last write, so a later owner that took a lock over keeps it. On a store that ignores the condition (see the conditional-delete limit under [Ownership epoch](#ownership-epoch)) the purge deletes by path; bounded by the stop-first procedure.
- **GCS `mvFile` ignores the source eTag**, so temp-path uniqueness (the `batchUuid` segment) is load-bearing for correctness on GCS.

## Migration and Compatibility

### Upgrading from the old single-lock system

The upgrade is **fully transparent**:

1. On first startup after upgrade, `open()` reads the existing master lock. Granular locks are not read at startup and none exist yet anyway.
2. When the first records arrive, each writer lazily attempts to load its granular lock from storage, finds none, and falls back to the master lock for `shouldSkip` decisions -- identical to pre-upgrade behavior.
3. On first commit, each writer creates its granular lock file. The two-tier system is now active.
4. On first `preCommit`, `globalSafeOffset` is written to the master lock.

No manual migration, no config changes, no downtime beyond the normal restart for deploying new JARs.

### Rolling upgrades

Kafka Connect assigns each partition to exactly one task at a time. During a rolling upgrade:

- Old tasks ignore granular lock files (they don't know about them).
- New tasks write granular locks alongside the master lock.
- The master lock is updated by both old code (via `update`) and new code (via `updateMasterLock`) with the same semantic.
- After all workers are upgraded, the new code is fully in control.

The fence on a recreated granular lock (see [Ownership epoch](#ownership-epoch)) holds only when every possible zombie runs this version. Until then:

- An old-version task can recreate a granular lock and commit on it with no ownership check. A new-version task that later loads such an empty lock still checks it.
- 0-byte lock blobs come only from old versions, and on S3 every 0-byte blob has the same eTag, so a cached 0-byte token would match a later 0-byte blob at the same path.
- The window closes only once no old-version worker process is alive, for example after a full restart of every worker. Stopping the connector does not prove that: a paused or partitioned old worker may not have exited.

### Rollback to old code

Granular lock files become orphaned (old code ignores them). They consume negligible storage and can be manually cleaned up. The master lock written by new code uses `committedOffset = globalSafeOffset - 1` (or `None` when `globalSafeOffset == 0`), which is semantically identical to what old code writes. Old code reads it and operates correctly; a `None` committed offset means old code treats the partition as fresh, which is the correct behavior when nothing has been committed.

### First restart after upgrade

Because the old master lock may have an incorrect offset (due to the regression bug), the first restart may replay already-committed records. Since no granular locks exist yet, these records will be re-processed (potential duplicates). This is the **same behavior as the old code** -- the upgrade does not make it worse. After the first successful batch, granular locks prevent this class of duplicate going forward.

---

## Connectors Covered

This architecture lives in `kafka-connect-cloud-common` and applies to all cloud sink connectors:

| Connector | Sink Task Class |
|-----------|----------------|
| Amazon S3 | `S3SinkTask` |
| Google Cloud Storage | `GCPStorageSinkTask` |
| Azure Data Lake Storage | `DatalakeSinkTask` |

All three extend `CloudSinkTask` and are wired through `WriterManagerCreator.from`, so the exactly-once guarantees propagate automatically with zero connector-specific code.

---

## Provider parity: `mvFile` idempotence on the crash-after-Copy boundary

The Copy phase of the commit chain (`Phase 2: Copy .temp-upload/<uuid> → final path`) is implemented by `StorageInterface.mvFile` on each provider. A crash between a successful Copy and the subsequent lock-file update leaves the final path populated but the granular lock still recording a `PendingState=[Copy]`. On the next restart, `ensureGranularLock` → `resolveAndCacheGranularLock` replays the Copy.

**The critical invariant**: `mvFile` must be **idempotent** — if the destination already exists (because Copy completed before the crash), re-running Copy must succeed without error rather than raising a conflict.

### Provider behaviour

| Provider | `mvFile` implementation | Idempotence on pre-existing destination |
|----------|------------------------|----------------------------------------|
| **Amazon S3** | `S3StorageInterface`: `copyObject` + `deleteObject` | S3 `copyObject` overwrites an existing destination unconditionally. If `src == dest` (destination equals source), the call succeeds harmlessly. No special handling needed. |
| **Google Cloud Storage** | `GCPStorageStorageInterface`: `storage.copy(CopyRequest)` + `delete` | The copy is sent first, conditional on the source being at the upload's generation (when the eTag is a number) and on the destination not existing; then the source is deleted, unconditionally. A 404 or 412 from the copy falls back to reading both objects: source gone with the destination present returns `Right(())`, both missing is an error (Fatal in the chain), and an existing destination is overwritten conditional on its current generation. A source found at a generation other than the recorded one is moved as found and logged at `WARN` (`mvFile: source generation differs from the recorded one`). |
| **Azure Data Lake Storage** | `DatalakeStorageInterface`: `fileClient.renameWithResponse` | ADLS `rename` fails if the destination exists. `mvFile` catches `BlobStorageException` where the source is absent and the destination exists, and returns `Right(())` with a `WARN` log, making the operation idempotent. The logged warning includes both source and destination paths so operators can identify crash-after-Copy recovery replays. |
| **In-memory (tests)** | `InMemoryStorageInterface`: map-based put/remove | The in-memory double mimics ADLS idempotence: if source is absent and destination is present, `mvFile` returns `Right(())` without modifying any state, allowing test scenarios to pre-seed a post-Copy world and verify recovery without hitting real cloud storage. |

### Why idempotence matters for exactly-once

Without idempotent Copy, a crash-after-Copy scenario would produce a spurious `FatalCloudSinkError` on the recovery replay (the provider would return a "destination already exists" error for the re-attempted Copy). This would:

1. Trigger `cleanUp(tp)`, evicting the granular lock cache.
2. Throw `FatalConnectException`, restarting the task.
3. On restart, `IndexManagerV2.open` reads the master lock (NOT the granular lock, which was evicted) and seeks the consumer to `masterOffset`. If the granular lock's `committedOffset` was ahead of the master lock, all records between the two are re-delivered and **re-written** to cloud storage — a duplication.

With idempotent `mvFile`, the recovery replay succeeds, the lock is cleared, and the commit completes cleanly. No duplication, no spurious task restart.

---

## Operational Constraints and Limits

This section documents known non-functional constraints that operators should be aware of when running with `PARTITIONBY` under high cardinality.

### Indexes directory must be unique per connector (Critical)

Lock file paths are derived from `<indexes-dir>/<connector-name>/.locks/<topic>/<partition>/`. If two connectors read the same topic names (even from different Kafka clusters) and write to the same bucket/prefix, they **must** use different indexes directories (`connect.<prefix>.indexes.name`). Otherwise their lock files collide: each connector overwrites the other's master and granular locks, leading to offset regression, duplicate data, and `FatalCloudSinkError` crashes due to eTag mismatches.

This constraint also applies when the same connector name is reused across environments (e.g. staging and production writing to the same bucket). The default indexes directory (`.indexes`) is shared, so at least one environment must override it.

### Writer accumulation under high cardinality (Mitigated)

Each active `Writer` holds a `FormatWriter` (typically 1-10 MB of heap for Parquet/Avro page buffers and dictionary encoders), an open `java.io.File` handle (one file descriptor), and commit-state metadata. Under high-cardinality `PARTITIONBY` (e.g. partitioning by `user_id` or `session_id` with millions of unique values), the connector creates a `Writer` per unique value.

**Mitigation**: `WriterManager` eagerly evicts all idle writers (those in `NoWriter` state) for the same `TopicPartition` whenever a new writer is created. Their `close()` is called, releasing the `FormatWriter` heap and file descriptor. The granular cache entry is deliberately **not** evicted -- it is left in the cache so that `cleanUpObsoleteLocks` can detect it as obsolete on the next `preCommit`. Writers in `Writing` or `Uploading` state are pinned and never evicted. See "Idle writer eviction" under "Lifecycle" for full details.

Note that eviction only applies to idle writers. If the workload simultaneously maintains a very large number of *active* writers (all in `Writing` state), the map grows without bound. This is an inherent constraint: active writers hold buffered data that cannot be discarded without data loss. Operators with such workloads must size heap and `ulimit -n` accordingly.

### GC timing in preCommit (High -- mitigated)

`cleanUpObsoleteLocks` runs inline during `preCommit` (only after a successful master lock update), but it now performs **no cloud I/O**. It evicts obsolete entries from the in-memory cache and enqueues their storage paths onto a `ConcurrentLinkedQueue`. Actual cloud deletes are performed asynchronously by a background `ScheduledExecutorService` that drains the queue at a configurable interval (`connect.<prefix>.indexes.gc.interval.seconds`, default 300s) and issues batched deletes (`connect.<prefix>.indexes.gc.batch.size`, default 1000 keys per call, with lock deletes capped at what the store sends as one request and temp-file deletes on S3 with batch delete capped at 1000 by the config). This decouples GC latency from `preCommit` entirely, eliminating the risk of `offset.flush.timeout.ms` breaches under high cardinality. See "Garbage collection" under "Lifecycle" for full details.

### Orphaned granular lock files (Mitigated)

`cleanUpObsoleteLocks` only operates on lock entries present in the in-memory cache. Granular lock files from prior runs that no longer receive data are never loaded into the cache and therefore accumulate in cloud storage over time. With high-cardinality `PARTITIONBY` and evolving partition keys (e.g. date-based partitioning), the number of orphaned files grows with each key rotation.

**Mitigation**: An automatic periodic orphan sweep discovers and deletes these files. The sweep is configurable via three properties:

| Property | Default | Description |
|----------|---------|-------------|
| `connect.<prefix>.indexes.gc.sweep.enabled` | `true` | Enable or disable the orphan sweep. |
| `connect.<prefix>.indexes.gc.sweep.interval.seconds` | `86400` (24h) | Interval between sweep runs. Only effective when the sweep is enabled. |
| `connect.<prefix>.indexes.gc.sweep.min.age.seconds` | `86400` (24h) | Minimum age a lock file must have before the sweep considers it for deletion. Files younger than this are skipped without a GET read. Should be >= the sweep interval. |
| `connect.<prefix>.indexes.gc.sweep.max.reads` | `1000` | Per-cycle GET cap across all partitions. When exhausted, remaining partitions are deferred to the next cycle. Values below 2 are treated as 2, with a warning: a pass spends one read on the master re-check and needs one more to read a lock. |

See "Orphaned lock sweep" under "Garbage collection" for the full sweep architecture, filtering logic, and exactly-once safety analysis.

**Commit-mode configuration**: the commit protocol is selected by:

| Property | Default | Description |
|----------|---------|-------------|
| `connect.<prefix>.exactly.once.commit.mode` | `granular` | `granular` (per-key locks, requires deterministic PARTITIONBY) or `batch` (all writers on a Kafka partition commit together through one master-lock CAS; routing-independent). Switching modes requires the connector to be stopped first. See [Partition-batch commit mode](#partition-batch-commit-mode-commitmodebatch). |

In `batch` mode no granular locks are created, so neither the GC drain nor the granular-lock sweep runs, and `indexes.gc.interval.seconds` and `indexes.gc.sweep.max.reads` are **inert**. Four keys drive the batch `.temp-upload` orphan sweep instead: `indexes.gc.sweep.min.age.seconds` is its age gate (at `open()` and periodically); `indexes.gc.sweep.enabled` (default `true`) turns on its periodic pass and `indexes.gc.sweep.interval.seconds` sets how often it runs; `indexes.gc.batch.size` is its delete-chunk size (at most 1000 on S3 with batch delete), and so also bounds how long a commit can wait on the sweep (see [Batch temps, retries and the orphan sweep (LC-349)](#batch-temps-retries-and-the-orphan-sweep-lc-349)). The `open()`-time sweep always runs, whatever `gc.sweep.enabled` says.

**Upgrading with `gc.batch.size` above 1000 on S3 with batch delete**: the value is now lowered to 1000 (one warning per task at startup). A temp-orphan backlog built up while those deletes failed is cleared by each partition's first `open()` (batch mode) or by the granular orphan sweep within one `gc.sweep.interval.seconds` (granular mode; keep, or turn on once, `gc.sweep.enabled`). In batch mode the first `open()` takes about ceil(N / 1000) x 0.1-0.3 s for N orphans in a partition (count them by listing that partition's `.temp-upload/` prefix). If that comes near `max.poll.interval.ms`, raise it above that figure for the first start, or delete the old `.temp-upload/` objects by hand first.

**Cost considerations**: LIST API calls are proportional to the number of owned partitions per sweep cycle (one call per partition). GET calls are globally capped at `gcSweepMaxReads`. Since the default sweep interval is 24 hours, the cost burst is infrequent. Operators with very high partition counts (thousands per task) should be aware of the LIST cost spike and can increase the sweep interval or disable the sweep if necessary.

**Known limitation -- marker orphans on task scale-down**: The sweep writes a marker file (`sweep-marker-<taskNo>.json`) into every distinct bucket the task owns partitions in. When the connector is scaled down (e.g. from 10 tasks to 5), marker files for tasks 5-9 remain in each bucket they previously wrote to. These are tiny JSON files (< 200 bytes each) and do not affect correctness or runtime behavior.

### Granular cache and writer map desync (Resolved)

Previously, the granular lock cache used a bounded `LinkedHashMap` with automatic LRU eviction. When the number of active partition keys exceeded the configured cache size, the cache silently evicted entries for active writers. On next flush, the writer detected the missing eTag and raised a `FatalCloudSinkError`, crashing a healthy task.

**Resolution**: The granular cache is now an unbounded `ConcurrentHashMap` with no automatic eviction. Entries are added when writers are created and removed by `cleanUpObsoleteLocks` (GC enqueue), `evictAllGranularLocks` (shutdown / rebalance / fatal-error rollback), or explicit `evictGranularLock` calls. `Writer.close()` deliberately does **not** evict cache entries, allowing `cleanUpObsoleteLocks` to detect obsolete keys. Idle writers are eagerly evicted from the writers map whenever a new writer is created for the same `TopicPartition`, keeping each partition's writer set lean and allowing lock file GC to proceed promptly. See "Lazy loading and in-memory cache" and "Idle writer eviction" under "Lifecycle" for full details.

### Lazy-load burst at startup (Medium)

After a crash with a large replay window and high cardinality, the first `put` call triggers a burst of synchronous cloud GETs -- one for each unique partition key in the replayed batch. This can cause the first `put` to take minutes, potentially triggering Kafka Connect timeouts.

**Mitigation (not yet implemented)**: Batch lazy-load reads using `parTraverse` with configurable parallelism to avoid overwhelming the cloud API, similar to how `open` already parallelizes master lock reads.

### Orphaned temp files (Medium)

When a zombie task's Phase 2 lock update fails after uploading to `.temp-upload/...`, the temp file is never cleaned up and no `PendingState` records its existence. These files accumulate silently. See "Zombie task and temp-upload fencing" for details.

**Mitigation**: Operators should run a periodic sweep to delete `.temp-upload/` files older than a configurable threshold (e.g. 2x the longest expected task runtime). For stronger guarantees, consider integration with a table format (Iceberg/Delta/Hudi) where file registration is atomic with the commit.

### Thundering herd commit (Resolved — selective commit)

`WriterCommitManager.commitWritersWithFilter` previously committed **all** writers for a `TopicPartition` when any one writer triggered a flush. Under high cardinality, one timer tick could trigger thousands of tiny commits (each writing a granular lock file + uploading a data file), creating a thundering herd of cloud API calls and inflating the blast radius of transient errors.

**Resolution**: Commit selection is now selective — only writers whose flush trigger fired (or, for `recommitPending`, only writers in `Uploading`) commit; sibling writers stay open. `globalSafeOffset` correctness no longer depends on fan-out at commit time; it comes from `WriterManager.getOffsetAndMeta` scanning every active writer's `firstBufferedOffset`. Schema rollover remains an explicit full-TP fan-out path (`commitForTopicPartition`) because format-boundary consistency requires it. See [Selective commit fan-out](#selective-commit-fan-out) for the full design and the new metrics that quantify the reduction.

**New operator contract**: With selective commit, `globalSafeOffset` advancement is bounded by the slowest active writer's `flush.interval`. For workloads with low-throughput partition keys, set `flush.interval` conservatively to bound consumer-group lag growth. The `safeOffsetBarrierWriters` JMX gauge reports the number of writers currently holding the barrier; it should fall to zero whenever every active writer has flushed.

### Selective commit fan-out

Commit triggers route through `WriterCommitManager` and now divide cleanly into selective and full-fan-out paths:

| Path | Selection | Used by |
|------|-----------|---------|
| `commitFlushableWriters` | Only writers where `shouldFlush == true` | Periodic / threshold-based commits driven from `WriterManager.commit` |
| `commitFlushableWritersForTopicPartition(tp)` | Only writers on `tp` where `shouldFlush == true` | Per-TP flush hooks |
| `commitPending` | Only writers where `hasPendingUpload == true` | `recommitPending` retry path after a transient upload failure |
| `commitForTopicPartition(tp)` | **All** writers on `tp`, regardless of trigger | **Schema rollover only** — preserved as full-TP fan-out so the format boundary is consistent across siblings |

For the selective paths, the BarrierSet — every active writer for the topic-partition — is unchanged: `WriterManager.getOffsetAndMeta` continues to compute `globalSafeOffset` from `min(firstBufferedOffset)` across the BarrierSet, and only falls back to `max(committedOffset) + 1` when no writer has buffered data. This means a sibling that does not commit during a selective cycle still bounds `globalSafeOffset` via its `firstBufferedOffset`, so Kafka offsets cannot run ahead of durable state.

**Metrics** exposed via JMX on `CloudSinkMetrics`:

- `safeOffsetBarrierWriters` — set every time `getOffsetAndMeta` runs; equals the number of writers contributing a `firstBufferedOffset` to the barrier.

Operators verify the reduction in cloud operations against these counters; safety is enforced by the `BarrierSet` and the safety-proof tests in `WriterManagerPreCommitTest`, `GranularLockScenarioTest`, and `WriterManagerOffsetInvariantsScenarioTest`.

### ADLS Gen2 startup 409 lock-storm with high tasks.max (Resolved)

When the connector is deployed fresh against an Azure Data Lake Storage Gen2 container with `tasks.max >= 3`, multiple tasks start concurrently and each attempts to write its master lock file for the first time. The lock path parent directories (`.indexes/<connector>/.locks/<topic>/`) do not yet exist, so the Azure SDK returns `404 PathNotFound` and the code falls into a directory-creation recovery path. All tasks for the same topic share the same parent directory, so they race on `DataLakeDirectoryClient.createIfNotExists()`. The losing task(s) receive a `409 PathAlreadyExists` response from HNS. Prior to the fix this 409 propagated as a `FatalCloudSinkError`, killing the task before it could write its lock file.

**Fix**: `DatalakeStorageInterface.createDirectoryIfNotExists` now treats a 409 from `createIfNotExists()` as success. The post-condition (the directory existing) is met by the winning task; the losing task proceeds to retry the file create. Non-409 exceptions still surface as `Left(FileCreateError)`.

**Affected versions**: All releases up to and including `11.7.2`. Fixed in `11.7.3` (backport) and master.

---

## Crash Safety Guarantees

| Scenario | Outcome |
|----------|---------|
| Crash after writer commit, before `preCommit` | Granular lock is up to date. Master lock may be stale. On restart, consumer re-reads from master lock offset. Granular locks deduplicate. **No data loss, possible replay (no duplication due to granular locks).** |
| Crash during `preCommit` (master lock update) | eTag-based atomic write means the master lock either updated or didn't. On restart, the last successful state is read. **No corruption.** |
| Crash during garbage collection | Items already enqueued in `gcQueue` but not yet drained are lost. Items already drained but whose batched delete was in flight may be partially deleted. In both cases the orphaned granular lock files are harmless -- they sit below the `masterOffset` watermark and are either re-enqueued on the next run or cleaned up by the periodic orphan sweep. **No impact on correctness.** |
| Crash with `PendingState` on a granular lock | `PendingState` is detected and resolved during **lazy load**, when the writer first calls `getSeekedOffsetForPartitionKey` for that partition key. If the local staging file still exists, the pending upload is completed. If the staging file is gone (the common case after a crash), `processPendingOperations` runs with `escalateOnCancel=false` (dead-worker recovery path): `fnIndexUpdate(committedOffset, None)` clears the `PendingState` and the records revert to "uncommitted". On replay from the master lock offset, these records are re-delivered and re-processed. The write is **re-done from scratch**, not resumed. **No data loss, no duplication.** |
| Crash with `PendingState` on master lock | Existing behavior, unchanged. On restart, pending operations are completed. **No data loss.** |
| Zombie task uploads to `.temp-upload/` but Phase 2 eTag update fails | Temp file is orphaned at `.temp-upload/...`. Final output path is unaffected. **No duplication.** Storage leak requires periodic sweep (see "Zombie task and temp-upload fencing"). |
| Master lock update fails repeatedly at `preCommit` | `preCommit` returns no offset for the affected partition -- Kafka Connect does not advance the consumer offset. Master lock remains stale. GC is skipped (it only runs after a successful master lock update), so all granular locks are preserved. On crash, consumer replays from the stale offset. Granular locks deduplicate already-committed records. **No data loss, no duplication.** After each failure `confirmMasterFenced` re-reads the lock once: transient errors keep the cached eTag and the next cycle retries; a landed write whose response was lost is adopted; a newer owner fences the partition and the task fails on its next `put()` (see "Ownership epoch"). |
| Transient cloud read error while loading a granular lock (`ensureGranularLock` / `loadGranularLock`) | `IndexManagerV2` returns `NonFatalCloudSinkError(swallowable=false)`. `CloudSinkTask.handleErrors` throws `RetriableIntegrityException` (a `FatalConnectException` subclass). No writer cleanup is performed (`rollBack() == false`), so the local staging file is preserved. Under `error.policy=RETRY`, the error is wrapped in `RetriableException` while retries remain; Kafka Connect re-delivers the same `put(records)` batch in-process without a task restart. On retry exhaustion, `RetriableIntegrityException` is rethrown and the task fails; Connect restarts it and `IndexManagerV2.open` reads the master lock and seeks the consumer back. Under `error.policy=NOOP` or `THROW`, `RetriableIntegrityException` is rethrown as-is (fail-fast) — the error is never silently swallowed, preventing the consumer offset from advancing past records whose deduplication floor is unknown. **No data loss, no duplication.** |
| Transient upload error during `Writer.commit` (cloud network error on Phase 1 of the `Upload → Copy` chain) | `processPendingOperations` propagates the `NonFatalCloudSinkError` as-is. Writer stays in `Uploading`, local staging file is preserved, `WriterManager.cleanUp` is **not** invoked. The next `put()` triggers `recommitPending` → `Writer.commit`, re-running the full chain from the same local file. **No data loss, no duplication.** Persistent failures eventually exhaust `RetryErrorPolicy`, the task is restarted, and `IndexManagerV2.open` seeks the consumer back to the last committed master lock offset. (Pre-fix: the first transient upload error was escalated to `FatalCloudSinkError`; `cleanUp` deleted the local staging file, causing permanent loss of all records accumulated across earlier `put()` calls -- `RetriableException` retries only the most recent batch.) |
| Fatal `put()` error triggers in-place rollback; Kafka Connect retries `put()` without a rebalance | `CloudSinkTask.handleErrors` calls `WriterManager.cleanUp(tp)`: all writers for the partition are closed, `safeOffsetHighWatermarks(tp)` is cleared, and the granular cache is evicted. `seekedOffsets` and `topicPartitionToETags` are **preserved** (the partition is still assigned to this task and the master lock in storage is unchanged). The retried `put()` creates fresh writers; the first subsequent `preCommit` re-seeds the high-watermark from the preserved `seekedOffsets` floor and `updateMasterLock` uses the preserved eTag to write the master lock normally. Consumer offset advance resumes. **No stalled consumer lag, no data loss, no duplication.** (Pre-fix behaviour: `cleanUp` cleared the master eTag, every subsequent `preCommit` returned `Left("Master index not found")`, and consumer lag grew without bound while writes continued.) |
| New record arrives for a previously evicted idle writer | The writer was in `NoWriter` state (committed, no buffered data) when evicted. A new writer is created, `ensureGranularLock` recreates the lock (or finds it still exists if GC hasn't run yet), and `getSeekedOffsetForPartitionKey` loads the offset from storage (or falls back to master lock offset if the lock was GC'd). `shouldSkip` correctly deduplicates already-committed records. **No data loss, no duplication.** |
| Idle writer with highest committed offset is evicted | The `safeOffsetHighWatermarks` map prevents `globalSafeOffset` from regressing below the previously reported value. The master lock retains the high watermark. GC decisions made at the previous (higher) threshold remain valid. On crash recovery, the consumer seeks to the non-regressed master lock offset and does not replay records whose granular locks were deleted. **No data loss, no duplication.** |
| GC enqueues lock for deletion, but new writer reclaims it before drain runs | `cleanUpObsoleteLocks` removes the cache entry and enqueues the file path. Before the background drain runs, a new writer calls `ensureGranularLock`, which re-reads the file from storage and re-populates the cache. When `drainGcQueue` runs, it checks `granularCache.containsKey(tp, pk)` and finds the reclaimed entry, skipping the delete. The new writer's eTag remains valid. **No data loss, no duplication.** |
| Crash during orphan sweep | The eTag-conditional write-before-sweep marker file prevents an immediate re-sweep on crash restart and prevents concurrent sweeps after a rebalance (only the task that wins the conditional write proceeds). Items already enqueued into `gcQueue` are subject to the same offset-gated and cache-gated deletion as regular GC items. Partially scanned partitions are deferred to the next sweep cycle. **No impact on correctness.** |
| Task restarts with higher master lock from previous instance | The high-watermark (`safeOffsetHighWatermarks`) is initialized on first `preCommit` from the master lock's `committedOffset + 1`. Even if the restarted task only sees partition keys with lower offsets, the `globalSafeOffset` floor is set from the persistent master lock, preventing regression. **No data loss, no duplication.** |
| Crash after selective commit, sibling still buffering | Selective commit advanced only the writers whose trigger fired; sibling writers on the same TP stayed in `Writing` with their `firstBufferedOffset` intact. `getOffsetAndMeta` therefore clamped the master lock at the sibling's `firstBufferedOffset`. On restart, the consumer is rewound to that floor: the committed writer's records are re-delivered alongside the sibling's, the committed writer's granular lock dedupes its already-persisted records (`shouldSkip` returns true for offsets `<= committedOffset`), and the sibling's records are processed for the first time. **No data loss, no duplication.** |

### Batch mode (`commit.mode=batch`): rows that differ

In batch mode the rows above still hold, but the mechanism differs on four points (see [Partition-batch commit mode](#partition-batch-commit-mode-commitmodebatch)):

- **Writer accumulation / commit unit.** All non-idle writers on a Kafka partition commit together through one master-lock CAS, not per-key. Deduplication is a topic-partition-level floor, not a per-key granular lock — so a crash/replay under a *different* key is deduplicated correctly (no silent loss). Pinned by `BatchCommitScenarioTest`.
- **GC.** Granular-lock GC and the granular-lock sweep do not run (no granular locks are created). A separate `.temp-upload` orphan sweep reaps aged batch temps at `open()` and, if `gc.sweep.enabled`, on a periodic schedule mirroring the granular sweep. Its deletes are serialised with commits per partition and fenced on the master lock's owner (LC-349). Pinned by [`BatchTempSweepTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/BatchTempSweepTest.scala).
- **Migration.** A granular → batch switch fences (eTag-bumps or resolves) every legacy lock at `open()` and purges them immediately once fenced — deduplication is master-only and never consults them, so nothing is gated on a batch watermark. Pinned by [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala).
- **Rollback.** A batch → granular switch is completed by the existing `processPendingOperations` (the pending chain is `[Copy x N]`), and the `createWriter` `max` hardening prevents a stale legacy lock from re-writing a committed record. Pinned by [`CommitModeSwitchTest`](../kafka-connect-cloud-common/src/test/scala/io/lenses/streamreactor/connect/cloud/common/sink/seek/CommitModeSwitchTest.scala).

---

## `lastReturnedSafeOffset` Role by Mode

`WriterManager` tracks the highest `globalSafeOffset` returned to Kafka Connect for a topic-partition within the current ownership episode in the `lastReturnedSafeOffset(tp)` map. Its role differs by connector mode:

**Non-PARTITIONBY (load-bearing).** `preCommit` and `Writer.commit()` advance `lastReturnedSafeOffset(tp)` and `seekedOffsets(tp)` on independent schedules. Between flushes, `lastReturnedSafeOffset` can sit strictly ahead of `durableFloor + 1` (where `durableFloor = getSeekedOffsetForTopicPartition(tp).value`). After a `cleanUp(tp)` in-place rollback the HWM is re-seeded as `max(durableFloor + 1, lastReturnedSafeOffset(tp))`. The `lastReturnedSafeOffset` term is load-bearing: without it the task could return a lower offset to Kafka Connect than it already reported, violating monotonicity.

**PARTITIONBY (defensive).** `IndexManagerV2.updateMasterLock` updates `seekedOffsets(tp)` atomically with each successful master-lock write, so in production `durableFloor + 1 == lastReturnedSafeOffset(tp)` after every successful cycle. The `lastReturnedSafeOffset` term in the `max(...)` seed is therefore redundant in value. It is preserved because the `IndexManager` trait does not enforce the lockstep contract; a future implementation that decouples the two would silently break post-`cleanUp` monotonicity without it.

The field is **cleared by `close(tp)`** (rebalance / shutdown) and **preserved across `cleanUp(tp)`** (in-place rollback). This asymmetry is intentional: `close(tp)` hands ownership to a new task instance, which re-seeds from the durable master lock; `cleanUp(tp)` keeps the same task instance in ownership, so the previously-reported HWM must survive.

---

## Master-Lock Write-Frequency Reduction and Metrics

### Dirty-flag gate

`WriterManager.preCommit` classifies each PARTITIONBY cycle into one of three `WriteDecision` cases:

- **`Skip`**: `globalSafeOffset == lastWrittenMasterSafeOffset(tp)` — no advancement to persist. The master lock is not written. The safe offset is still returned to Kafka Connect.
- **`WriteRoutine`**: `globalSafeOffset > lastWrittenMasterSafeOffset(tp)` — the dirty flag is true; `updateMasterLock` is called once.
- **`WriteForced`**: a lifecycle force point is active (partition revoke, task stop, or the first `preCommit` after a `cleanUp(tp)` in-place rollback). Structurally identical to `WriteRoutine` but tagged with the trigger reason for metrics.

### Forced-write lifecycle points

| Trigger | `ForcedWriteReason` tag | Source |
|---------|------------------------|--------|
| Partition revocation / rebalance | `Revoke` | `WriterManager.close(partitions, Revoke)` from `CloudSinkTask.close(partitions)` |
| Task stop / shutdown | `Stop` | `WriterManager.closeForStop()` |
| Post-`cleanUp(tp)` next `preCommit` | `PostCleanUp` | `forceWriteAfterCleanUp` set in `cleanUp(tp)` |

### JMX metric decomposition

The following counters are exposed on `CloudSinkMetrics`:

| Counter | Semantics |
|---------|-----------|
| `masterLockUpdates` | **All successful writes** — routine and forced combined. The universal success counter. |
| `masterLockFailures` | All failed writes — routine and forced combined. |
| `masterLockWriteSkipped` | Cycles where the dirty-flag gate suppressed the write (`Skip` branch). |
| `masterLockWriteForcedRevoke` | `WriteForced(Revoke)` attempts (success or failure). |
| `masterLockWriteForcedStop` | `WriteForced(Stop)` attempts. |
| `masterLockWriteForcedPostCleanUp` | `WriteForced(PostCleanUp)` attempts. |
| `masterLockDirtyWindowCycles` | Cycles that entered the dirty window (`globalSafeOffset > lastWritten`). |
| `masterLockOpenOwnershipLost` | `open()` calls failed because another instance took the partition over between this open's read of the master lock and its ownership write (see "Ownership epoch"). Not a preCommit write; not part of the sums above. |

**Aggregation rules:**

- `masterLockWriteForced*` counters record **attempts**, not successes. A forced write that fails increments the per-reason counter but NOT `masterLockUpdates`.
- Do **not** compute `masterLockUpdates + masterLockWriteForced*` — that double-counts every forced success.
- Cost-saving ratio: `masterLockWriteSkipped / (masterLockWriteSkipped + masterLockUpdates + masterLockFailures)`.
- Forced successes (approximate): `(masterLockWriteForcedRevoke + masterLockWriteForcedStop + masterLockWriteForcedPostCleanUp) - forced_failures`, where `forced_failures` must be inferred from `masterLockFailures` (no per-reason failure counter is exposed).

---

## Summary

| Concern | Before (single lock) | After (two-tier locks) |
|---------|---------------------|----------------------|
| **Duplication** | Writers overwrite each other's committed offset → offset regression → replayed records are re-written | Each writer has its own granular lock → no interference → `shouldSkip` is per-writer accurate |
| **Data loss** | `preCommit` returns max committed offset → Kafka advances past uncommitted buffered data → crash loses records | `preCommit` returns `min(firstBufferedOffset)` → Kafka never advances past uncommitted data |
| **Exactly-once** | Not guaranteed with PARTITIONBY | Guaranteed: no data loss (globalSafeOffset invariant) + no duplication (granular lock dedup) + monotonicity (globalSafeOffset never regresses) + one-record-overlap invariant (GC/sweep preserve lock at masterOffset) |
| **Writer accumulation** | N/A (single writer per partition) | Idle writers eagerly evicted on every new writer creation; active writers pinned. Cache grows/shrinks in lockstep -- no desync. |
| **Migration** | N/A | Fully transparent, zero-downtime upgrade |
| **Rollback** | N/A | Safe: master lock is backward-compatible, granular locks are ignored by old code |

---

## JMX metrics

All data lake sink tasks (S3, GCS, Azure Data Lake) expose a single MBean per task:

```
io.lenses.streamreactor.connect.cloud.sink:type=metrics,name=<connectorName>,task=<taskNo>
```

The MBean is registered at task start and unregistered at task stop. Attributes are purely additive — existing dashboards for granular-lock and GC metrics keep working without changes.

### A. Ingest throughput

| Attribute | Type | Description |
|-----------|------|-------------|
| `RecordsReceivedTotal` | counter | Cumulative records in all `put()` calls. |
| `RecordsWrittenTotal` | counter | Records forwarded to `writerManager.write` (null-filtered, skip-filtered). |
| `NullRecordsSkippedTotal` | counter | Records dropped because value was null and `skipNullValues` is enabled. |
| `LastPutEpochMillis` | gauge | Wall-clock epoch of the last completed `put`. 0 before first call — primary liveness signal. |
| `PutTimerCount` | timer | Number of `put` invocations timed. |
| `PutTimerSumMillis` | timer | Sum of all `put` latencies. |
| `PutTimerMaxMillis` | timer | Maximum single `put` latency observed. |

### B. File / commit lifecycle

| Attribute | Type | Description |
|-----------|------|-------------|
| `FilesOpenedTotal` | counter | New files started (NoWriter → Writing transitions). |
| `FilesCommittedTotal` | counter | Successful commits (upload + index update complete). |
| `FilesFailedTotal` | counter | Failed commit attempts (includes transient failures that are later retried). |
| `BytesWrittenTotal` | counter | Cumulative bytes written to cloud storage across committed files. |
| `RecordsCommittedTotal` | counter | Cumulative records included in committed files. |
| `CommitTimerCount` | timer | Number of commits timed. |
| `CommitTimerSumMillis` | timer | Sum of commit latencies (seal + upload + index update). |
| `CommitTimerMaxMillis` | timer | Maximum single commit latency. |

### C. Per-cloud storage SDK timings

The following attributes are instrumented via the `StorageInterfaceWithMetrics` decorator. Upload, Copy, and Get expose a full `Count/SumMillis/MaxMillis` latency triplet plus an `ErrorsTotal` counter because their latency is operationally relevant (hot path or lock-read diagnosis). Delete and List are background-only paths (GC drain and orphan sweep); only their `ErrorsTotal` counter is exposed.

| Attribute prefix | Wraps | Instrumentation |
|-----------------|-------|-----------------|
| `StorageUploadTimer*` + `StorageUploadErrorsTotal` | `uploadFile` | Latency triplet + errors. Hot-path data write. |
| `StorageCopyTimer*` + `StorageCopyErrorsTotal` | `mvFile` | Latency triplet + errors. Indexed-mode commit and master-lock path. |
| `StorageGetTimer*` + `StorageGetErrorsTotal` | `getBlobAsStringAndEtag` | Latency triplet + errors. Granular/master lock reads and sweep loads. |
| `StorageDeleteErrorsTotal` | `deleteFile` / `deleteFiles` / `deleteFilesIfMatch` | Errors only. GC drain and the temp-file Delete of a legacy chain — background path. A conditional delete refused on version, or of a missing object, is not an error; a `deleteFilesIfMatch` call with any failed object counts once. |
| `StorageListErrorsTotal` | `listKeysRecursive` / `listFileMetaRecursive` | Errors only. Orphan sweep and index manager listings — background path. |

Full attribute list for uploads (same `Count/SumMillis/MaxMillis/ErrorsTotal` shape applies to Copy and Get):

| Attribute | Type | Description |
|-----------|------|-------------|
| `StorageUploadTimerCount` | timer | Number of `uploadFile` calls. |
| `StorageUploadTimerSumMillis` | timer | Sum of `uploadFile` latencies. |
| `StorageUploadTimerMaxMillis` | timer | Maximum `uploadFile` latency. |
| `StorageUploadErrorsTotal` | counter | Failed `uploadFile` calls. |

### D. Pending-operation retries & error classification

| Attribute | Type | Description |
|-----------|------|-------------|
| `PendingOperationRetriesTotal` | counter | Transient upload failures deferred to the next `recommitPending`. Each increment means the file is still on disk and will be retried. |
| `SinkErrorsFatalTotal` | counter | Errors classified as Fatal — task fails immediately. |
| `SinkErrorsRetriableTotal` | counter | Errors classified as Retriable — Kafka Connect re-delivers the batch. |
| `SinkErrorsNonFatalTotal` | counter | Errors classified as NonFatal — may be swallowed depending on error policy. |

### E. Schema / skip / seek diagnostics

| Attribute | Type | Description |
|-----------|------|-------------|
| `SchemaRolloversTotal` | counter | Schema rollover events — full TP flush triggered by an incompatible schema change. |
| `DuplicateRecordsSkippedTotal` | counter | Records skipped because the offset was already committed (index dedup). |
| `SeekOnOpenAppliedTotal` | counter | Partitions for which `context.offset(...)` was called during `open` (consumer seek-back). |
| `RebalanceClosesTotal` | counter | `close(partitions)` calls from Kafka Connect. A high rate signals an unstable consumer group. |
| `PartitionsFenced` | counter | Fencing episodes: a partition this task found a newer owner on (a newer lock epoch, or another owner on the master lock). Re-owned and fenced again counts twice. The task fails on its next `put()`; restart it. Usually a stopped zombie, but clock skew can also cause it (see "Ownership epoch"). |
| `GranularLockOwnershipBumps` | counter | Granular locks written under an older ownership epoch that this task took over (rewrote with its own epoch) when it loaded the key, including a take-over whose write landed with its response lost, confirmed by the re-read. At most one per loaded key per ownership episode. |
| `GranularLockOwnershipBumpRaces` | counter | Granular-lock take-over writes that failed, of any cause (another instance wrote the key in between, the write's response was lost, or a transient write error); each is re-read and decided again. Because transient errors count, a steady rate alone is not proof of overlapping task instances. |
| `GranularLockOwnershipChecks` | counter | Master-lock reads made to confirm partition ownership before an empty granular-lock token is cached: after a create, a 0-byte repair or load, a take-over of an empty lock, or a reload of this task's own empty lock. Rises in bursts after a rebalance (keys created but not committed) and after a rollback clean-up. Never made on the commit path. A fence it finds counts in `PartitionsFenced`. |

### F. Current state gauges

| Attribute | Type | Description |
|-----------|------|-------------|
| `InFlightUploads` | gauge | Writers currently in `Uploading` state. Sustained elevation signals slow storage or a stalled retry loop. |
| `MillisSinceLastCommit` | gauge | Milliseconds since the last successful commit. 0 before first commit. Primary "task stuck" signal — pair with `FilesCommittedTotal` rate. |

### Existing attributes (unchanged)

`WriterCount`, `IdleWriterEvictions`, `GranularCacheSize/Hits/Misses`, `GcQueueDepth`, `GcLocksEnqueued/Deleted/SkippedReclaimed/SkippedRevoked` (`SkippedRevoked` also counts items skipped for a fenced partition), `GcLocksSkippedChanged` (GC deletes refused because the lock was rewritten after it was selected; expected around rebalances. A count that keeps growing with no rebalances means the store refuses conditional deletes, and obsolete locks accumulate), `GcDeleteFailures/Retries`, `MasterLockUpdates/Failures/WriteSkipped/WriteForcedRevoke/Stop/PostCleanUp`, `MasterLockWriteForcedRevoke/StopFailures/PostCleanUpFailures`, `MasterLockDirtyWindowCycles`, `MasterLockDirty`, `SafeOffsetBarrierWriters`, `SweepRuns`, `SweepOrphansEnqueued`, `SweepGetBudgetUsed` (includes the master re-check), `SweepSkippedOwnershipLost` (partition sweeps that selected locks but enqueued none, because the master lock no longer showed this task's last write).

### Recommended `jmx_exporter` rules

Add the following block to your Prometheus JMX exporter configuration to scrape all lake-sink MBean attributes with the task and connector labels:

```yaml
rules:
  # Existing lake-sink MBean — matches all attributes including the 65 new ones
  - pattern: >-
      io\.lenses\.streamreactor\.connect\.cloud\.sink<type=metrics,
      name=([^,]+),task=(\d+)><>(\w+)
    name: lenses_cloud_sink_$3
    type: GAUGE
    labels:
      connector: "$1"
      task: "$2"
    attrNameSnakeCase: true
```

**Rate / alert rules** (PromQL examples):

```promql
# Is the task processing records?
rate(lenses_cloud_sink_records_received_total[5m]) > 0

# Task-stuck alert: no commit in the last 5 minutes
lenses_cloud_sink_millis_since_last_commit > 300000

# Upload error rate (any cloud)
rate(lenses_cloud_sink_storage_upload_errors_total[5m]) / rate(lenses_cloud_sink_storage_upload_timer_count[5m])

# Transient upload retry pressure
rate(lenses_cloud_sink_pending_operation_retries_total[5m]) > 0

# Fatal errors (task will fail soon)
increase(lenses_cloud_sink_sink_errors_fatal_total[1m]) > 0
```

---

## Known Issues and Resolutions

### A. Migration-probe transient-403 cascade (Resolved in 11.7.4)

#### Background

Connectors upgrading from **9.x → 10.x** have their master lock path automatically migrated on-the-fly by `IndexManagerV2.open()`. In 9.x the lock lived at `<indexDir>/.locks/<topic>/<partition>.lock`; 10.x moved it to `<indexDir>/<connector>/.locks/<topic>/<partition>.lock` to prevent two connectors on the same topic from sharing a lock. The migration is a single HEAD + rename per partition, triggered on every `CloudSinkTask.open()` callback.

#### Root cause

`migrateOldPathIfExists` checks whether the legacy path exists via `pathExists`. Any error other than HTTP 404 was immediately wrapped in `FatalCloudSinkError` and thrown, killing the task. Because `CloudSinkTask.open()` is invoked on every partition assignment (task startup, rebalance, partition recovery), a single transient cloud error during a rebalance window would kill every task as Kafka re-ran `open()` on survivors — producing a cascading 36/36 task failure.

#### The one-sided idempotence gate

The fix adds a re-probe on `Left(PathError)`. The safety predicate is **"old path is positively absent"** — that alone proves migration is unnecessary regardless of the new-path state:

- `Right(false)` on the first probe → fast path, no migration (migration is provably unnecessary). The old path is treated as absent and `migrateOldPathIfExists` returns success without re-probing.
- `Left(PathError)` on first probe → re-probe old path:
  - Re-probe `Right(false)` → migration is unnecessary (old positively absent). Log warning, return success. This covers scenarios A (fresh deployment, new=false) and B (established 10.x+, new=true).
  - Re-probe `Right(true)` → genuine 9.x file present (scenario C). Proceed to `mvFile` as normal.
  - Re-probe `Left(_)` → cloud genuinely unavailable. Surface the original error as `FatalCloudSinkError`. The task will be retried by Kafka Connect on the next assignment once the cloud-side condition clears.

This means transient 5xx errors during rebalance no longer cascade. For scenarios A and B (all established deployments), the re-probe returns `Right(false)` once the transient window clears and the cascade stops.

#### ADLS HNS + SharedKey: 403 is consumed as "absent" before the re-probe gate

On ADLS Gen2 accounts with Hierarchical Namespace and SharedKey auth, the storage layer returns **403** (not 404) for a non-existent path. `DatalakeStorageInterface.pathExists` therefore maps a 403 `DataLakeStorageException` to `Right(false)` (logged at WARN), the same as a 404. This changes the entry point for 403 on ADLS: a 403 on the old-path probe is now consumed at the **first-probe `Right(false)` arm above** — "old path provably absent ⇒ migration skipped" — and never reaches the `Left(PathError)` re-probe gate.

The re-probe gate above still governs **genuine non-403 transient errors** (5xx, network timeouts), where `pathExists` returns `Left(PathError)`; the cascade mitigation it documents is unchanged for those. Only the 403 entry point moved.

This is safe under the HNS model: 403 indicates non-existence, so an *existing* 9.x lock would not return 403, and skipping migration when the old path is absent is correct. The caveat is that 403-as-absent assumes 403 is used exclusively to mask non-existence — not as a genuine per-path authorization denial on an object that does exist. On master this behaviour arrived together with the `mvFile` 403 idempotence guard; on `release/11.7.5` the `pathExists` 403→absent mapping shipped earlier (PR #357) and the `mvFile` guard was backported separately.

> **Provider scope:** the 403→absent mapping is ADLS-only. `AwsS3StorageInterface.pathExists` and `GCPStorageStorageInterface.pathExists` do not remap 403, so on S3/GCS a 403 still surfaces as `Left(PathError)` and flows through the re-probe gate exactly as described above.

#### Scope

- All cloud providers (ADLS-observed; the probe code path is shared).
- Customers running 9.x who upgrade directly: if a transient cloud error occurs on the very first `open()` (the one that would perform the actual migration), the task still fails with a `FatalCloudSinkError` — by design, because the alternative risks losing 9.x pending state. Recovery is a task restart once the cloud-side error clears.

---

### B. Non-atomic ADLS lock write — 0-byte poison file cascade (Resolved in 11.7.4)

#### Root cause

`DatalakeStorageInterface.writeBlobToFile` previously wrote lock files via three sequential REST calls: `createFile(path, overwrite=false)` → `append(bytes)` → `flush`. **Between steps 1 and 3 the lock file was publicly readable as a 0-byte blob.** If the writer died or was revoked between `createFile` and `flush` — kill signal, partition revocation, `RetriableIntegrityException`, JVM exit — the 0-byte blob stayed at the lock path permanently with no cleanup.

This bug is **ADLS Gen2 only**. S3 and GCP use single-request put APIs (`putObject`, `storage.create`) which are atomic.

#### How one 0-byte file killed 20+ tasks

1. Any subsequent task reading the lock calls `getBlobAsObject` → reads 0-byte body → JSON decode fails → `RetriableIntegrityException` (unswallowable).
2. Task failure triggers consumer-group rebalance → partition moves to a new task → same lock → same failure.
3. Over enough rebalances, one poison file kills task after task. The customer's 20+ failed tasks from a single 0-byte blob matches this exactly.

#### Fix B.1 — Atomic write via `.tmp` + `renameWithResponse`

`writeBlobToFile` now writes via a per-task temp blob (`<path>.tmp.<lockUuid>`) and renames it atomically to the destination:

1. Create `.tmp.<lockUuid>` with `overwrite=true` (task-owned, uncontended).
2. `append` + `flush` into the temp blob.
3. `renameWithResponse(bucket, finalPath, null, destinationConditions, null, context)` — rename is atomic in ADLS Gen2 HNS. The eTag/NoOverwrite precondition is applied to the **destination** slot (slot 4), not the source slot (slot 3).
4. On any failure between steps 1-3, `deleteFileIfExists(tmpPath)` cleans up the temp blob. The orphan sweep (see below) is the safety net for hard crashes.

The post-rename eTag is read from the rename **response headers** (`response.getHeaders.getValue("ETag")`), not from a subsequent property lookup, which eliminates an ambiguous-success window.

The numeric precondition status code changes from 409 (old `createFile(false)`) to 412 (rename-based). All callers consume only the `Left(FileCreateError)` wrapper, not the underlying status code, so semantic parity is preserved.

**HNS required**: Rename atomicity depends on Hierarchical Namespace (HNS) being enabled on the ADLS Gen2 account. HNS is a pre-existing requirement for exactly-once.

#### Fix B.2 — Load-path recovery via EmptyFileError (no manual cleanup required)

A new `EmptyFileError(path, eTag)` error type is returned by `getBlobAsObject` when the response body has **literal length 0** (non-zero corrupt JSON keeps today's `GeneralFileLoadError`/`FatalCloudSinkError` behaviour — it may contain committed state we cannot parse).

`EmptyFileError` carries the destination eTag so callers can issue an `ObjectWithETag(idx, eTag)` conditional overwrite (`setIfMatch(eTag)` on the destination) — taking atomic ownership of the poison file. Using `NoOverwriteExistingObject` here would always 412 because the file exists.

Call-site recovery:

- **`ensureGranularLock`**: on `EmptyFileError`, overwrites via `ObjectWithETag(eTag)`. On 412 (concurrent take-over), re-reads and resolves normally.
- **`loadGranularLock`**: on `EmptyFileError`, returns `None` offset **and** caches the eTag so `updateForPartitionKey` does not fatal on cache miss.
- **`open()` master lock**: on `EmptyFileError`, writes `ObjectWithETag(IndexFile(lockOwner, prevOffset, None), eTag)` via `setIfMatch(eTag)`, populates `topicPartitionToETags` with the post-write eTag. `pendingOperationsProcessors` is **not** invoked — the 0-byte blob proves no `PendingState` was ever durably recorded.
- **`readAndEnqueue` (sweep)**: on `EmptyFileError`, enqueues for deletion (ageThreshold already enforced by `classifyLockFile`).

**For clusters running the fixed build, existing 0-byte poison files from before the upgrade are recovered automatically on the next read — no manual cleanup required.**

#### Fix B.2b — Orphan `.tmp` sweep

`sweepPartition` now enumerates and deletes files matching `<key>.lock.tmp.*` older than `ageThreshold` (default 86400 s = 24 h). GET-free; uses `listFileMetaRecursive` metadata only. Catches residue from tasks that died hard between temp create and rename. The threshold is intentionally generous to exceed the worst-case rename round-trip plus retry budget.

#### Fix B.2c — Zero-byte `.lock` sweep (ADLS-only optimisation)

Zero-byte `.lock` blobs older than `ageThreshold` are swept, which prevents their indefinite accumulation after an upgrade from a pre-fix build. They were first queued straight from the listing (`size == Some(0L)`, populated from `PathItem.getContentLength`), without a GET. They are now read like every other lock: the GC delete is conditional on the version it selected, which the listing does not carry, and the read classifies what is stored now, so a lock repaired after the listing is kept. The read's `EmptyFileError` arm queues a still-empty blob at the version read; it costs one budgeted GET per such blob.

#### Manual recovery (pre-upgrade clusters only — do not run mid-upgrade)

For clusters **not yet on the fixed build**, delete `Content-Length == 0` blobs under `.indexes/<connector>/.locks/...` whose `lastModified` is older than the configured `connect.gc.sweep.minage.seconds` (default `86400` = 24 hours), then restart FAILED tasks.

**Why the 24-hour threshold**: the same age bound protects against deleting a `.tmp` blob that an in-flight slow write was about to rename. "~30 seconds" is unsafe — shorter than the worst-case rename round-trip plus retry budget on a stressed ADLS account.

**Mid-upgrade**: do **not** run the manual delete script while any task is running the fixed build. Either complete the upgrade across all tasks before running cleanup, or rely on the automatic recovery (recommended).
