package avh.ckc.core.polling.partition

import avh.ckc.core.metrics.ConsumerPartitionStats
import avh.ckc.core.metrics.RecordHandoffReason
import avh.ckc.core.polling.partition.offset.OffsetTracker
import avh.ckc.core.polling.partition.offset.OffsetTrackerSnapshot
import avh.ckc.core.VisibleForTesting
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.common.TopicPartition
import kotlin.time.Duration

/**
 * State owned by one poll loop for one partition assignment.
 *
 * Wraps [OffsetTracker] for a single [TopicPartition] and allows resetting
 * offset tracking when the consumer position changes (rebalance / seek).
 *
 * Intentionally minimal: serves as an extension point for future per-partition
 * state without poll-loop/worker call sites changes.
 */
internal class PartitionState(
    val topicPartition: TopicPartition,
    private val maxTrackedOffsets: Int = 1_048_576,
    override val tracksProcessedOffsets: Boolean = true,
    generation: Long = 1L
) : ConsumerPartitionStats {
    internal val maxTrackedOffsetsPerPartition: Int
        get() = maxTrackedOffsets

    @Volatile
    private var offsetTracker: OffsetTracker = OffsetTracker(-1, maxCapacityBits = maxTrackedOffsets)
    private var initialized = false
    private var nextObservedOffset = 0L
    private var latestAcceptedOffset = -1L
    private var acceptedRecordsSinceCommit = 0L
    private var completedRecordsAtLastAttempt = 0L
    private var confirmedSnapshotProgress = -1L
    private var oversizedSnapshotProgress: Long? = null
    val lease = PartitionLease(this, generation)
    @Volatile
    private var accepting = true
    private var activePipelines = 0
    private val revokeSignal = CompletableDeferred<Unit>()

    private var initialOffset = -1L

    /** Last offset confirmed by Kafka, or null until this assignment has a saved position. */
    internal var lastCommittedOffset: Long? = null
        private set

    internal val commitBaselineOffset: Long
        get() = lastCommittedOffset ?: initialOffset

    override val topic: String
        get() = topicPartition.topic()

    override val partition: Int
        get() = topicPartition.partition()

    override val offsetTrackerBitCapacity: Int
        get() = offsetTracker.bitCapacity

    override val offsetTrackerCompletedAhead: Int
        get() = offsetTracker.completedAhead

    override val offsetTrackerHoleOffsets: Int
        get() = offsetTracker.holeOffsets

    /**
     * Initializes the tracker from a Kafka commit or from a position selected for reading.
     */
    fun init(initialPosition: Long, forceReset: Boolean = false, positionCommitted: Boolean = true) {
        val offset = initialPosition - 1
        if (forceReset || !initialized || offset != commitBaselineOffset) {
            offsetTracker = OffsetTracker(offset, maxCapacityBits = maxTrackedOffsets)
            nextObservedOffset = initialPosition
            latestAcceptedOffset = offset
            acceptedRecordsSinceCommit = 0L
            resetCommitTracking()
        }
        initialOffset = offset
        lastCommittedOffset = offset.takeIf { positionCommitted }
        initialized = true
    }

    /**
     * Restores the tracker from committed Kafka offset plus CKC offset metadata.
     *
     * Kafka stores the next offset to consume, while [OffsetTracker] stores the last committed offset.
     * If the in-memory tracker already matches Kafka's committed offset, keep it: workers may have marked
     * additional offsets processed while the rebalance was in progress.
     */
    fun init(committedOffset: Long, snapshot: OffsetTrackerSnapshot, forceReset: Boolean = false) {
        val lastCommittedOffset = committedOffset - 1
        if (forceReset || !initialized || lastCommittedOffset != commitBaselineOffset) {
            offsetTracker = OffsetTracker(
                initialProcessedOffset = lastCommittedOffset,
                snapshot = snapshot,
                maxCapacityBits = maxTrackedOffsets
            )
            nextObservedOffset = committedOffset
            latestAcceptedOffset = lastCommittedOffset
            acceptedRecordsSinceCommit = 0L
            resetCommitTracking()
        }
        this.lastCommittedOffset = lastCommittedOffset
        initialized = true
    }

    /** Advances the processed frontier and returns the offset backlog not yet confirmed by Kafka. */
    @VisibleForTesting
    fun advanceAndGetPendingOffsetsCount(): Long {
        offsetTracker.advanceProcessedFrontier()
        return offsetTracker.lastProcessedOffset - commitBaselineOffset
    }

    private fun resetCommitTracking() {
        completedRecordsAtLastAttempt = 0L
        confirmedSnapshotProgress = offsetTracker.snapshotProgress
        oversizedSnapshotProgress = null
    }

    fun advanceAndCountRecordsSinceCommitAttempt(): Long {
        // Keep the tracking window moving even when no commit is due.
        offsetTracker.advanceProcessedFrontier()
        return offsetTracker.completedRecords - completedRecordsAtLastAttempt
    }

    /** Returns records accepted since the last successful freshness-first commit. */
    fun acceptedRecordsPendingCommit(): Long = acceptedRecordsSinceCommit

    fun advanceAndGetCommitData(forceMetadata: Boolean = false): OffsetCommitData? {
        if (!initialized) return null
        val tracker = offsetTracker
        return synchronized(tracker) {
            tracker.advanceProcessedFrontier()
            val offset = tracker.lastProcessedOffset
            val progress = tracker.snapshotProgress
            if (offset <= commitBaselineOffset && !forceMetadata &&
                (progress == confirmedSnapshotProgress ||
                    (offset == lastCommittedOffset && progress == oversizedSnapshotProgress))
            ) return null
            if (tracker.bitCapacity > COMPACTION_CHECK_THRESHOLD_BITS) {
                tracker.compact()
            }
            // Completions after this copy still count toward the next threshold, even if commitSync fails.
            completedRecordsAtLastAttempt = tracker.completedRecords
            OffsetCommitData(
                offset = offset,
                advancedOffsetsCount = (offset - commitBaselineOffset).coerceAtLeast(0),
                offsetTrackerSnapshot = tracker.snapshot(),
                snapshotProgress = progress
            )
        }
    }

    fun recordOversizedSnapshot(commitData: OffsetCommitData) {
        oversizedSnapshotProgress = requireNotNull(commitData.snapshotProgress)
    }

    fun markCommitted(commitData: OffsetCommitData, metadataIncluded: Boolean) {
        markCommitted(commitData.offset)
        if (metadataIncluded) {
            confirmedSnapshotProgress = requireNotNull(commitData.snapshotProgress)
        }
    }

    /** Returns the latest accepted position without depending on processing completion. */
    fun getAcceptedCommitData(): OffsetCommitData? {
        if (!initialized) return null
        if (latestAcceptedOffset <= commitBaselineOffset) return null
        return OffsetCommitData(
            offset = latestAcceptedOffset,
            advancedOffsetsCount = acceptedRecordsSinceCommit,
            offsetTrackerSnapshot = null
        )
    }

    /** Confirms that Kafka successfully committed [offset]. */
    fun markCommitted(offset: Long) {
        val maximumCommittableOffset = maxOf(offsetTracker.lastProcessedOffset, latestAcceptedOffset)
        require(offset <= maximumCommittableOffset) {
            "Committed offset $offset is ahead of ready offset $maximumCommittableOffset"
        }
        if (offset >= commitBaselineOffset) {
            lastCommittedOffset = offset
        }
        if (offset >= latestAcceptedOffset) {
            acceptedRecordsSinceCommit = 0L
        }
        if (!tracksProcessedOffsets) lease.confirmCommit(offset)
    }

    /**
     * Marks a record offset as fully processed by a worker.
     */
    fun markProcessed(offset: Long) {
        offsetTracker.markProcessed(offset)
    }

    /**
     * Observes a record delivered by Kafka and closes any offset gap before it.
     *
     * Kafka preserves offset order within a partition but may omit offsets removed by compaction, retention,
     * or filtering. The delivered record itself remains pending until a worker calls [markProcessed].
     */
    fun observe(offset: Long): Boolean {
        if (offset < nextObservedOffset) return true
        if (offset > nextObservedOffset) {
            if (offsetTracker.lastProcessedOffset >= nextObservedOffset - 1) {
                offsetTracker.skipContiguousProcessedRange(nextObservedOffset, offset)
            } else {
                if (!offsetTracker.canTrack(offset)) return false
                offsetTracker.markProcessedRange(nextObservedOffset, offset)
            }
        }
        if (!offsetTracker.canTrack(offset)) return false
        nextObservedOffset = offset + 1
        return true
    }

    /** Records a position accepted from Kafka by a freshness-first runtime. */
    fun accept(offset: Long) {
        if (offset <= latestAcceptedOffset) return
        latestAcceptedOffset = offset
        acceptedRecordsSinceCommit++
    }

    fun isProcessed(offset: Long): Boolean =
        offsetTracker.isProcessed(offset)

    /** Closes admission for this assignment before revoke/loss cleanup begins. */
    fun revoke() {
        synchronized(this) { accepting = false }
        // A resumed worker may finish through the queue while an admission waits on this monitor.
        revokeSignal.complete(Unit)
    }

    /** A queue mutation may inspect another partition's lease while holding its own assignment lock. */
    fun currentLease(): PartitionLease? =
        lease.takeIf { accepting }

    /** Serializes queue admission with the point that closes this assignment. */
    @Synchronized
    fun mutateQueueWhileAssigned(mutate: () -> Unit): Boolean {
        if (!accepting) return false
        mutate()
        return true
    }

    /** Atomically validates ownership and registers the whole processing pipeline as in-flight. */
    @Synchronized
    fun tryStart(): Boolean {
        if (!accepting) return false
        activePipelines++
        return true
    }

    /**
     * Waits for retry backoff while allowing revoke to interrupt it. The final synchronized check is
     * the admission point for the next attempt, just as [tryStart] is for the whole pipeline.
     */
    suspend fun awaitRetryPermission(retryDelay: Duration): Boolean {
        val signal = synchronized(this) {
            if (!accepting) {
                null
            } else {
                revokeSignal
            }
        } ?: return false

        if (retryDelay.isPositive()) {
            val revoked = withTimeoutOrNull(retryDelay) {
                signal.await()
                true
            } == true
            if (revoked) return false
        }

        return synchronized(this) {
            accepting
        }
    }

    @Synchronized
    fun finish() {
        if (activePipelines > 0) {
            activePipelines--
            if (activePipelines == 0) (this as java.lang.Object).notifyAll()
        }
    }

    /** Poll-thread revoke wait. Workers never need the poll thread to make progress. */
    @Synchronized
    fun awaitPipelines(deadlineNanos: Long): Boolean {
        while (activePipelines > 0) {
            val remaining = deadlineNanos - System.nanoTime()
            if (remaining <= 0L) return false
            val millis = remaining / 1_000_000L
            val nanos = (remaining % 1_000_000L).toInt()
            (this as java.lang.Object).wait(millis, nanos)
        }
        return true
    }

    @VisibleForTesting
    internal fun trackerRefForTest() = offsetTracker

    private companion object {
        const val COMPACTION_CHECK_THRESHOLD_BITS = 8 * 1_024
    }
}

/** Ownership identity and confirmed commit frontier for one assignment generation. */
internal class PartitionLease(
    val state: PartitionState,
    val generation: Long
) {
    val topicPartition: TopicPartition get() = state.topicPartition
    private var committedOffset = -1L
    private var endReason: RecordHandoffReason? = null
    private val abandoned = mutableListOf<Pair<Long, (RecordHandoffReason?) -> Unit>>()

    // A null handoff reason means Kafka confirmed a commit covering the discarded record.
    fun reportAbandoned(offset: Long, report: (RecordHandoffReason?) -> Unit) {
        val reason = synchronized(this) {
            when {
                offset <= committedOffset -> null
                endReason != null -> endReason
                else -> {
                    abandoned += offset to report
                    return
                }
            }
        }
        report(reason)
    }

    fun confirmCommit(offset: Long) {
        val committed = synchronized(this) {
            if (endReason != null) return
            committedOffset = maxOf(committedOffset, offset)
            if (abandoned.isEmpty()) return
            val (covered, pending) = abandoned.partition { (recordOffset, _) -> recordOffset <= committedOffset }
            abandoned.clear()
            abandoned.addAll(pending)
            covered
        }
        committed.forEach { (_, report) -> report(null) }
    }

    fun end(reason: RecordHandoffReason) {
        val remaining = synchronized(this) {
            if (endReason != null) return
            endReason = reason
            abandoned.toList().also { abandoned.clear() }
        }
        remaining.forEach { (_, report) -> report(reason) }
    }
}
