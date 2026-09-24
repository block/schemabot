🤖 Adversarial review of #602 at 85016b651699263d1e93995b83b00e386071f9a8: **1 blocking, 7 non-blocking.**

I read the handler, the runner state machine (`BackfillRunner`, `BatchPrecomputer`, `BatchQueuer`, `BatchAwaiter`), `DbRunPartition`, `DbBackfillRun.setState`, `LeaseHunter`, and the Hibernate, DynamoDB v2, static and S3 client operators. I ran the tests attached to B1, N2 and N4 against this head and traced everything else to the cited lines. The Copilot threads (stale range-end snapshot, API dump, precompute reset, overall percentage clamp, binary cursors) are already addressed at this head, so I skip them.

## What holds up (verified in code)

- **The check-then-write race is closed.** `DbRunPartition` has `@Version`. `DbBackfillRun.setState` bulk-updates partitions with `version = version + 1`, and `LeaseHunter` writes the lease under the same version. If an unpause, a lease claim or a runner's progress write lands between the paused/lease check and the flush in `EditPartitionCursorHandlerAction.compareAndSetCursor` (L112-159), the editor's `UPDATE ... WHERE version = ?` fails and the transaction re-runs from the top, so it sees `NOT_PAUSED` or `LEASE_ACTIVE`. The stale `run_state = PAUSED` that Hibernate would otherwise write back is also fenced by this.
- **Two concurrent edits.** The second one hits the version check, re-runs, and gets `SNAPSHOT_STALE` if it touches the field the first one changed. Edits to different fields (cursor vs end) can both land, which is fine.
- **No stale precompute write after the reset.** `run()` only calls `clearLease()` after `runBlocking` returns, and the precomputer's `precomputing_done` write runs on that same single-thread loop. Once `lease_token` is null, no old runner can write counts back.
- **Binary cursors.** An end-only edit never assigns `pkey_cursor`, so the stored bytes are written back unchanged.
- **S3.** `S3DatasourceBackfillOperator.prepareBackfill` requires `range.end == null` and creates partitions with only a start, so `storedEnd == null` rejects them on the server (handler L141). See B1 for why this is incidental.
- **A completed partition inside a paused backfill is not editable.** `setState` skips COMPLETE partitions, so the `partitionRecord.run_state != PAUSED` check rejects them.
- **Pause and cancel.** `checkAndUpdateLeaseAndPersistState` sets `running = false` on any non-RUNNING state, and `cancelChildren()` cancels the new `delay` loop in `BatchAwaiter`.

## Blocking (1)

This one should be fixed in this PR before merge.

### B1. Edits are allowed for any client with a text end, not only clients that honor a custom end (verified by test)
The server only refuses ends that are null or non-UTF-8. Any client whose partitions have a UTF-8 end is editable, and the server never validates the new value against the client's key format. I traced two of them.
- **DynamoDB v2.** The partition end is `v2:<offset>/<count>` (`KeyRanges.kt`). `DynamoDbBackfillOperator.getNextBatchRange` iterates `for (i in start until minOf(start + 1, end))`.
  - An end `<= start`, for example the edit `v2:0000000000/0000000010`, yields no batches, so the partition completes having scanned nothing. Its segment is skipped.
  - An end beyond `start+1` makes the partition scan the neighbouring partitions' segments, which duplicates their work.
  - A malformed end throws in `decodeSegment` in both the precomputer and the queuer, which burns the backoff schedule and auto-pauses the run. After resume it loops again, and the only way out is another edit.
- **Static client.** `end.toInt()` throws on any non-numeric value. The end is exclusive here but inclusive for Hibernate (`<= end`). The form warning says "use the client's range-end convention" but gives the operator no way to know it.
Fix: gate this on an explicit per-client capability. For example, carry a `supports_range_end_edit` flag from `PrepareBackfillResponse` and persist it, or an allowlist by connector or backfill type. Also say in the PR text that the only gating today is "end is non-null". A cheaper fallback is to refuse when the backfill's client type is not Hibernate, jOOQ or SQLDelight, and to validate that `new_range_end` is not less than `pkey_range_start`, treating the compare as opaque only where the client defines ordering.

<details><summary>Test case: the edit accepts any text end for a DynamoDB partition (passes at this head)</summary>

Added to `EditPartitionCursorActionTest`. `createPausedBackfill` takes the partition range as two new parameters that default to the current `"1"` and `"17701296"`, so the existing tests are unchanged.

```kotlin
  // A DynamoDB v2 partition ("1 of 2" over four segments) has a text range end, so the edit
  // accepts any new end for it, including ends the client cannot use.
  @ParameterizedTest
  @ValueSource(
    strings = [
      "v2:0000000001/0000000004", // before the partition's first segment: segments 2..3 are skipped
      "v2:0000000004/0000000004", // unchanged here, but the same edit on "0 of 2" rescans segments 2..3
      "9000", // a Hibernate-style end: every getNextBatchRange then throws
    ],
  )
  fun `accepts any text range end for a DynamoDB partition`(newEnd: String) {
    val id = createPausedBackfill("1 of 2", "v2:0000000002/0000000004", "v2:0000000004/0000000004")

    inScope {
      val response = editPartitionCursorHandlerAction.get(id, onlyPartitionId(id), "", null, newEnd, "v2:0000000004/0000000004")

      assertThat(response.statusCode).isEqualTo(303)
      assertThat(rangeEndOf(id)).isEqualTo(newEnd)
    }
  }
```
</details>

<details><summary>Test case: what the DynamoDB v2 client does with those ends (passes at this head)</summary>

A new file, `client-dynamodb-v2/src/test/kotlin/app/cash/backfila/client/dynamodbv2/DynamoDbEditedRangeEndTest.kt`. It drives `getNextBatchRange` the way the runner does, with the ends from the test above.

```kotlin
package app.cash.backfila.client.dynamodbv2

import app.cash.backfila.client.dynamodbv2.DynamoDbSegmentingTest.SegmentingBackfill
import app.cash.backfila.client.dynamodbv2.DynamoDbSegmentingTest.SegmentingBackfill.SegmentingParameters
import app.cash.backfila.client.internal.BackfillOperatorFactory
import app.cash.backfila.client.misk.TestingModule
import app.cash.backfila.embedded.Backfila
import app.cash.backfila.embedded.BackfillRun
import app.cash.backfila.embedded.createDryRun
import app.cash.backfila.protos.clientservice.GetNextBatchRangeRequest
import app.cash.backfila.protos.clientservice.KeyRange
import jakarta.inject.Inject
import misk.testing.MiskTest
import misk.testing.MiskTestModule
import okio.ByteString
import okio.ByteString.Companion.encodeUtf8
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

/**
 * Drives the DynamoDB client with partition range ends that the range-end edit accepts, the way
 * the runner would after an operator edits a paused partition. Two partitions over four segments:
 * "0 of 2" owns segments 0..1 and "1 of 2" owns segments 2..3.
 */
@MiskTest(startService = true)
class DynamoDbEditedRangeEndTest {
  @Suppress("unused")
  @MiskTestModule
  val module = TestingModule()

  @Inject lateinit var backfila: Backfila

  @Inject lateinit var operatorFactory: BackfillOperatorFactory

  @Test
  fun `an edited end below the start completes the partition without scanning its segments`() {
    val run = prepare()
    val partition = run.partition("1 of 2")

    val scanned = scanSegments(run, "1 of 2", KeyRange(partition.start, "v2:0000000001/0000000004".encodeUtf8()))

    // Segments 2 and 3 are never scanned, yet the partition reports no more batches.
    assertThat(scanned).isEmpty()
  }

  @Test
  fun `an edited end past the partition rescans a neighbouring partition's segments`() {
    val run = prepare()
    val partition = run.partition("0 of 2")

    val scanned = scanSegments(run, "0 of 2", KeyRange(partition.start, "v2:0000000004/0000000004".encodeUtf8()))

    // Segments 2 and 3 belong to partition "1 of 2", which scans them as well.
    assertThat(scanned).containsExactly(0, 1, 2, 3)
  }

  @Test
  fun `an edited end in another client's key format fails every batch range request`() {
    val run = prepare()
    val partition = run.partition("1 of 2")

    // A numeric end, as an operator would type for a Hibernate backfill, passes the edit's
    // only check (non-null, UTF-8) and then fails each getNextBatchRange the runner retries.
    assertThatThrownBy {
      scanSegments(run, "1 of 2", KeyRange(partition.start, "9000".encodeUtf8()))
    }.isInstanceOf(IllegalArgumentException::class.java)
  }

  private fun prepare(): BackfillRun<SegmentingBackfill> =
    backfila.createDryRun<SegmentingBackfill>(parameters = SegmentingParameters(segmentCount = 4, partitionCount = 2))

  private fun BackfillRun<*>.partition(name: String): KeyRange =
    prepareBackfillResponse.partitions.single { it.partition_name == name }.backfill_range

  /** Calls getNextBatchRange until it returns no batches, the way the runner does, and returns the segments scanned. */
  private fun scanSegments(run: BackfillRun<*>, partitionName: String, range: KeyRange): List<Int> {
    val operator = operatorFactory.create(SegmentingBackfill::class.java.name, run.backfillRunId)
    val segments = mutableListOf<Int>()
    var previousEndKey: ByteString? = null
    while (true) {
      val batches = operator.getNextBatchRange(
        GetNextBatchRangeRequest.Builder()
          .backfill_id(run.backfillRunId)
          .partition_name(partitionName)
          .backfill_range(range)
          .previous_end_key(previousEndKey)
          .parameters(run.parameters)
          .batch_size(100L)
          .scan_size(10_000L)
          .compute_count_limit(1L)
          .precomputing(false)
          .dry_run(true)
          .build(),
      ).batches
      if (batches.isEmpty()) return segments
      check(segments.size < 16) { "runaway scan: $segments" }
      batches.forEach { segments += it.batch_range.start.utf8().substringAfter("v2:").substringBefore("/").toInt() }
      previousEndKey = batches.last().batch_range.end
    }
  }
}
```
</details>

## Non-blocking (7): fine as follow-ups

None of these needs to hold the merge. They are ordered by how likely they are to hurt an operator; N1 to N3 are the ones I would pick up first.

### N1. No audit trail for an edit that changes a partition's persisted scope
`EditPartitionCursorHandlerAction.kt` L112-159 writes no `DbEventLog` and never reads the caller. Pause and resume (`BackfillStateToggler`) and settings changes (`UpdateBackfillAction`) both write an event with `user = principal`. Cursor edits had the same gap before, but this PR adds the one edit that can silently drop records, and it also discards the precomputed counts. The event log is the only place an operator can later see that the end was 1000 and is now 199, who changed it, and why the counts reset.
Fix: save a `DbEventLog(type = CONFIG_CHANGE, partition_id = partition.id, user = caller.principal, message = "partition X: range end old -> new, cursor old -> new")` in the same transaction. Add a test that asserts it.

### N2. Nothing stops an end that is before the start, before the cursor, or an extension (verified for Hibernate; acceptance verified by test)
The PR text says "shorten", but L149 accepts any non-blank string.
- **New end below the start.** For Hibernate, `selectMaxBound` runs `WHERE pkey >= start AND pkey <= end`, which is empty. The partition completes immediately and processes nothing. A typo such as `100` instead of `1000` skips the remaining records, and the UI then reports success (the progress is clamped to 100%).
- **New end equal to or before the cursor.** This completes cleanly with no rescan, since the scan uses `> cursor AND <= end`. That is correct, but it relies on a Hibernate-specific query and there is no test for equal, below, or the Hibernate extension case.
- **Extending the end.** This is accepted. It is safe for a single Hibernate partition. For sharded or opaque clients it can overlap with other partitions.
Fix: if the intent is shrink-only, enforce it. Otherwise say extension is allowed, and require the end to be at least the start where the client defines an ordering. Add tests for each case.

<details><summary>Test case: the edit accepts an end below the start (passes at this head)</summary>

Added to `EditPartitionCursorActionTest`, with the same `createPausedBackfill` change as in B1.

```kotlin
  @Test
  fun `accepts a range end below the range start`() {
    val id = createPausedBackfill("only")

    inScope {
      val response = editPartitionCursorHandlerAction.get(id, onlyPartitionId(id), "", null, "0", "17701296")

      // The partition's range is now 1..0, so it completes without scanning a row.
      assertThat(response.statusCode).isEqualTo(303)
      assertThat(rangeEndOf(id)).isEqualTo("0")
    }
  }
```
</details>

### N3. The completion wait applies to every run and can leave a partition stuck (verified by trace; the PR notes the risk)
`BatchAwaiter.kt` L53-57 now blocks every partition's completion on `metadata.precomputingDone`. Before this PR a partition whose scan finished before the precompute simply completed. Now a client whose precompute RPC fails deterministically (including the malformed-end case in B1) turns a finished partition into a pause loop: `BatchPrecomputer` (L102) reports each failure to `BackfillRunner.onRpcFailure`, which pauses the run once the backoff schedule is used up (L279-284), resume re-finishes the empty queue, the wait repeats, and so on. The loop ends only when an edit gives the client an end it accepts, or when the backfill is cancelled.
Fix: scope the wait to the case the edit creates, for example only when the partition was reset (a durable marker, or a precompute cursor of null combined with a non-null backfilled count), and let the legacy case complete as it did. Alternatively cap the wait and complete anyway after N failures with an event log entry. The loop also never checks `running`; cancellation is its only exit, which works today only because the lease monitor cancels children.

### N4. A padded end is stored verbatim and then fails every batch range request (verified by test)
`takeIf { it.isNotBlank() }` (L58-59) only rejects all-whitespace input. `" 17701000"` or `"17701000\n"` from a pasted value is accepted and stored as typed. `IdPrimaryKeyCursorAdapter.fromByteString` uses `toLongOrNull()`, which does not trim, so `HibernateBackfillOperator.getNextBatchRange` (L180, `getOrThrow()`) throws `NumberFormatException` on every call for that partition. Trimming is not safe for string keys, so reject leading or trailing whitespace for numeric key types, or at least echo the exact end back in the confirmation and the event log.

<details><summary>Test case: the edit stores a padded end as typed (EditPartitionCursorActionTest)</summary>

```kotlin
@ParameterizedTest
@ValueSource(strings = [" 17701000", "17701000\n"])
fun `stores a range end with surrounding whitespace verbatim`(newEnd: String) {
  val id = createPausedBackfill("only")

  inScope {
    val response = editPartitionCursorHandlerAction.get(id, onlyPartitionId(id), "", null, newEnd, "17701296")

    assertThat(response.statusCode).isEqualTo(303)
    assertThat(rangeEndOf(id)).isEqualTo(newEnd)
  }
}
```
</details>

<details><summary>Test case: the Hibernate client fails on that end (new HibernateEditedRangeEndTest in client-misk-hibernate)</summary>

```kotlin
@MiskTest(startService = true)
class HibernateEditedRangeEndTest {
  @Suppress("unused")
  @MiskTestModule
  val module: Module = ClientMiskTestingModule(false)

  @Inject @ClientMiskService
  lateinit var transacter: Transacter

  @Inject lateinit var backfila: Backfila

  @Inject lateinit var operatorFactory: BackfillOperatorFactory

  @Test
  fun `an edited end with no padding scans`() {
    val ids = createMenus(5)
    val run = backfila.createDryRun<SinglePartitionHibernateTestBackfill>()

    assertThat(nextBatchRange(run, "${ids[2]}").batches).isNotEmpty()
  }

  @Test
  fun `an edited end with a leading space fails every batch range request`() {
    val ids = createMenus(5)
    val run = backfila.createDryRun<SinglePartitionHibernateTestBackfill>()

    // The edit accepts and stores this end; each getNextBatchRange the runner retries then throws.
    assertThatThrownBy { nextBatchRange(run, " ${ids[2]}") }.isInstanceOf(NumberFormatException::class.java)
  }

  @Test
  fun `an edited end with a trailing newline fails every batch range request`() {
    val ids = createMenus(5)
    val run = backfila.createDryRun<SinglePartitionHibernateTestBackfill>()

    assertThatThrownBy { nextBatchRange(run, "${ids[2]}\n") }.isInstanceOf(NumberFormatException::class.java)
  }

  private fun nextBatchRange(run: BackfillRun<*>, end: String): GetNextBatchRangeResponse {
    val partition = run.prepareBackfillResponse.partitions.single()
    return operatorFactory.create(SinglePartitionHibernateTestBackfill::class.java.name, run.backfillRunId)
      .getNextBatchRange(
        GetNextBatchRangeRequest.Builder()
          .backfill_id(run.backfillRunId)
          .partition_name(partition.partition_name)
          .backfill_range(KeyRange(partition.backfill_range.start, end.encodeUtf8()))
          .parameters(run.parameters)
          .batch_size(10L)
          .scan_size(100L)
          .compute_count_limit(1L)
          .precomputing(false)
          .dry_run(true)
          .build(),
      )
  }

  private fun createMenus(times: Int): List<Id<DbMenu>> = transacter.transaction { session ->
    List(times) { session.save(DbMenu("chicken")) }
  }
}
```
</details>

### N5. ETA goes negative after a recount (verified by trace)
Historical `backfilled_matching_record_count` is kept, and `computed_matching_record_count` restarts from the range start, not from the cursor. If the new end is below the cursor, `remaining = computed - backfilled` in `BatchAwaiter` (L139-148) is negative and the `eta` gauge is set to a negative value. Clamp to 0, or skip the gauge when `remaining <= 0`.

### N6. The edit stays reachable by GET with a broad capability (pre-existing, widened)
`@Authenticated(capabilities = ["users"])` and `@Get` mean any user, including via a link, can change a paused partition's range end. Before this PR the worst case was a moved cursor. Now it can also silently narrow the scope of a backfill. This is not new in kind, but it is a good moment to move the mutation to POST and to confirm the same per-service access check other mutating actions use.

### N7. Smaller points
- **The "stale" message lost its useful part.** `SNAPSHOT_STALE` no longer includes the current cursor, which the old message did. The form shows a lossy `utf8()` of a binary end in the placeholder, and its hidden `range_end_snapshot` is lossy too, so the submit is always rejected in that case. Disable the end field when the stored end is not valid UTF-8, as is already done for null.
- **A stale estimate after a reset.** The edit resets only the precompute fields (`EditPartitionCursorHandlerAction` L153-156). `estimated_record_count` keeps its pre-edit value.
- **Clone.** `CloneBackfillAction` copies `backfillRange()` from the source partition for the same-range clone types, so an edited end is propagated to the clone, with its cursor when continuing. This is not documented, and `estimated_record_count` is copied unchanged.
- **Test-infra change.** `BackfilaTestingModule` now reads `BACKFILA_TEST_DATABASE` from the environment. It is unrelated to this change; keep it out of the PR or document it.

## Test coverage against the PR's claims

- Covered: end-only edit preserves binary cursor, lossy end rejected, null end rejected, stale snapshots, lease token with expired and unexpired lease, non-paused partitions, unchanged end keeps counts, recount waits (`precomputingDelayMs`), pause while waiting.
- No test would fail if broken:
  - **Concurrent interleavings.** There is no test that an unpause or lease claim between the check and the write is rejected. The tests only exercise sequential staleness. The guard is `@Version`, which nothing asserts.
  - **Audit log.** There is none and no test for one (N1).
  - **Non-Hibernate clients.** No coverage that a client with a non-null UTF-8 end but no end support (Dynamo, static) is refused. The S3 claim is only tested as "end is null" (B1).
  - **End values.** No test for an end below the start, a padded end, or an extension (N2 and N4).
  - **Old JVM signature.** The 4-arg `get` overload has no caller test, only the API dump line.
  - **Completion wait.** No test covers a failing precompute leaving a finished partition stuck or auto-pausing (N3).

## Summary
The write path is sound: the version column closes the check-then-write race, and the cursor bytes and lease handling hold up. The one blocking item is client scoping (B1): today the only gate is "the end is non-null", which lets an edit silently skip or duplicate DynamoDB segments. Everything else is non-blocking and can land as follow-ups, starting with the audit trail (N1), end validation (N2) and the completion wait (N3).

*This review was written by an AI agent (Claude Code, Opus 5.5) on behalf of Armand Parajon. The tests attached to B1, N2 and N4 were run against this head and pass. Every other finding was traced to the cited lines at this head.*
