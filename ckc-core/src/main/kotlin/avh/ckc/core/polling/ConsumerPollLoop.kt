package avh.ckc.core.polling

import avh.ckc.core.AssignedPartitionSnapshot
import avh.ckc.core.kafka.KafkaConsumerConfigAdapter
import avh.ckc.core.PollLoopStateSnapshot
import avh.ckc.core.ProcessingMode
import avh.ckc.core.VisibleForTesting
import avh.ckc.core.metrics.BackpressureAction
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.LifecycleOutcome
import avh.ckc.core.metrics.RecordHandoffReason
import avh.ckc.core.metrics.onFreshnessAssignmentEnd
import avh.ckc.core.polling.partition.OffsetCommitData
import avh.ckc.core.polling.partition.PartitionRegistry
import avh.ckc.core.polling.partition.PartitionState
import avh.ckc.core.polling.partition.offset.OffsetTrackerMetadata
import avh.ckc.core.polling.partition.offset.OffsetTrackerMetadataContext
import avh.ckc.core.processing.PolledRecordSink
import avh.ckc.core.isFreshnessFirst
import avh.ckc.core.tracksProcessedOffsets
import kotlinx.coroutines.*
import org.apache.kafka.clients.consumer.*
import org.apache.kafka.clients.consumer.ConsumerConfig.GROUP_ID_CONFIG
import org.apache.kafka.clients.consumer.ConsumerConfig.MAX_POLL_RECORDS_CONFIG
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.AuthenticationException
import org.apache.kafka.common.errors.AuthorizationException
import org.apache.kafka.common.errors.InvalidConfigurationException
import org.apache.kafka.common.errors.WakeupException
import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicBoolean
import java.util.regex.Pattern
import kotlin.concurrent.Volatile
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.cancellation.CancellationException
import kotlin.time.Duration.Companion.nanoseconds
import kotlin.time.toKotlinDuration

/**
 * Single-thread Kafka poll loop + dispatch into [recordSink].
 *
 * Design notes:
 * - KafkaConsumer is confined to a dedicated single thread (not thread-safe).
 * - Kafka performs configured key and value deserialization inside poll().
 *
 * Processing modes:
 * - AT_LEAST_ONCE_NO_ORDERING: non-blocking dispatch via `trySend` + `pause/resume`
 *   with bounded local stash and explicit contiguous commits.
 * - Freshness-first modes: best-effort dispatch with explicit commits of the latest
 *   accepted position, independent of processing completion.
 *
 * Invariants (AT_LEAST_ONCE_NO_ORDERING):
 * - Poll loop never suspends on dispatch.
 * - Queue backpressure pauses all assigned partitions; tracker pressure pauses only the affected partition.
 * - Offsets are committed only when contiguous-ready (via [PartitionState]).
 */
internal class ConsumerPollLoop<K, V>(
    val id: Int,
    parentContext: CoroutineContext,
    private val processingMode: ProcessingMode,
    private val commitIntervalMs: Long,
    private val commitRecordsThreshold: Int,
    private val metrics: ConsumerMetrics<K, V>,
    private val consumerProperties: Map<String, Any?>,
    private val consumerConfigAdapter: KafkaConsumerConfigAdapter,
    private val topics: List<String>?,
    private val topicsPattern: Pattern?,
    private val fixedAssignment: Map<TopicPartition, Long>? = null,
    private val recordSink: PolledRecordSink<K, V>,
    private val partitionStateRegistry: PartitionRegistry,
    private val kafkaConsumerFactory:
        (consumerProperties: Map<String, Any?>) -> KafkaConsumer<K, V> = {
            KafkaConsumer(it)
        },
) : ConsumerPollLoopControl {
    private var activeStash: ArrayDeque<ConsumerRecord<K, V>>? = null
    private var activeUnobservedRecords: MutableSet<ConsumerRecord<K, V>>? = null
    private var activeTrackerBlockedRecords: MutableSet<ConsumerRecord<K, V>>? = null
    private var activeTrackerPausedPartitions: MutableSet<TopicPartition>? = null

    @Volatile
    private var maximumObservedStashSize = 0

    @Volatile
    private var globalPauseActive = false
    private val backpressurePausedPartitions = mutableSetOf<TopicPartition>()

    @VisibleForTesting
    internal val maximumObservedStashSizeForTest: Int
        get() = maximumObservedStashSize

    @Volatile
    private var partitionHandoffTimeoutNanos = PARTITION_HANDOFF_TIMEOUT_NANOS

    @Volatile
    private var processingCancellationTimeoutNanos = PARTITION_HANDOFF_TIMEOUT_NANOS

    @Volatile
    private var shutdownDrainTimeoutNanos = PARTITION_HANDOFF_TIMEOUT_NANOS

    @Volatile
    private var shutdownDeadlineNanos: Long? = null

    @Volatile
    private var recoveryTimeoutNanos = RECOVERY_TIMEOUT_NANOS

    @Volatile
    private var recoveryRetryBackoffMillis = RECOVERY_RETRY_BACKOFF_MILLIS

    @Volatile
    private var recoveryDeadlineNanos: Long? = null

    @Volatile
    private var recoveringLostAssignment = false

    @Volatile
    private var lastRecoveryReason: String? = null

    private var recoveryStartedNanos: Long? = null
    private var recoveryMetricActive = false
    /** Dedicated poll thread (KafkaConsumer thread-safety). */
    private val dispatcher = Executors
        .newSingleThreadExecutor { r -> Thread(r, "kafka-poll-$id").apply { isDaemon = true } }
        .asCoroutineDispatcher()

    /**
     * Poll loop scope confined to [dispatcher].
     *
     * - SupervisorJob: failure in a sibling coroutine should not automatically cancel this loop.
     * - Inherits parent context (except Job) to preserve structured concurrency boundaries.
     */
    private val lifecycleJob = SupervisorJob(parentContext[Job])
    private val scope = CoroutineScope(
        lifecycleJob +
                parentContext.minusKey(Job) +
                dispatcher +
                CoroutineName("ConsumerPollLoop-$id")
    )
    private val resourceReleaseStarted = AtomicBoolean(false)
    private val forceCloseOnExit = AtomicBoolean(false)
    private val resourceReleaseCompletion = CompletableDeferred<Unit>()

    private var job: Job? = null

    /** Assigned partition states (mutated only on poll thread via rebalance callbacks). */
    private val assignedPartitions = mutableSetOf<PartitionState>()

    @Volatile
    private var assignedPartitionSnapshot: List<AssignedPartitionSnapshot> = emptyList()

    private val log = LoggerFactory.getLogger(this::class.java)

    /** Set from outside poll thread to initiate graceful shutdown. */
    @Volatile
    private var shutdownRequested = false

    @Volatile
    private var started = false

    @Volatile
    private var running = false

    @Volatile
    private var lastPollEpochMillis: Long? = null

    @Volatile
    private var lastPollRecordCount: Int? = null

    @Volatile
    private var lastCommitAttemptEpochMillis: Long? = null

    @Volatile
    private var lastCommitSucceeded: Boolean? = null

    /** Used to call wakeup() from outside poll thread. */
    @Volatile
    private var consumerRef: Consumer<K, V>? = null

    /** Completed when tracked at-least-once shutdown tail is drained (caller should cancel job afterwards). */
    private val readyForShutdownSignal = CompletableDeferred<Unit>()
    private val finalizedShutdownSignal = CompletableDeferred<Unit>()
    private val readinessSignal = CompletableDeferred<Unit>()

    @Volatile
    private var finalizationRequested = false

    @Volatile
    private var shutdownPaused = false

    private val consumerGroupId: String by lazy {
        requireNotNull(consumerConfigAdapter.getString(GROUP_ID_CONFIG)) {
            "Kafka consumer group.id is required for tracked offset metadata"
        }
    }

    override fun start(): Job {
        check(job == null)
        started = true
        job = scope.launch { runLoop() }
        return job!!
    }

    override fun readiness(): Deferred<Unit> = readinessSignal

    /**
     * Phase 1 shutdown: request draining and pause poll().
     * Phase 2: loop completes [readyForShutdownSignal] once stash drained and poll returns empty.
     */
    override fun prepareForShutdown(): Deferred<Unit> {
        return prepareForShutdown(System.nanoTime() + shutdownDrainTimeoutNanos)
    }

    override fun prepareForShutdown(deadlineNanos: Long): Deferred<Unit> {
        shutdownDeadlineNanos = deadlineNanos
        shutdownRequested = true
        if (!started) {
            readyForShutdownSignal.complete(Unit)
            finalizedShutdownSignal.complete(Unit)
        }
        consumerRef?.wakeup()
        return readyForShutdownSignal
    }

    /** Bounds Kafka client close when a feature-owned runtime has exhausted its cleanup deadline. */
    override fun abort() {
        forceCloseOnExit.set(true)
        consumerRef?.wakeup()
    }

    override fun finalizeShutdown(): Deferred<Unit> {
        finalizationRequested = true
        // The drained loop rechecks this flag after its short empty-poll delay. A wakeup here could
        // remain pending when the loop exits and interrupt the final commit instead of a poll.
        return finalizedShutdownSignal
    }

    override fun stateSnapshot(): PollLoopStateSnapshot =
        PollLoopStateSnapshot(
            id = id,
            started = started,
            running = running,
            shutdownRequested = shutdownRequested,
            assignedPartitions = assignedPartitionSnapshot,
            lastPollEpochMillis = lastPollEpochMillis,
            lastPollRecordCount = lastPollRecordCount,
            lastCommitAttemptEpochMillis = lastCommitAttemptEpochMillis,
            lastCommitSucceeded = lastCommitSucceeded,
            recovering = recoveringLostAssignment,
            lastRecoveryReason = lastRecoveryReason
        )

    override fun configurePartitionHandoffTimeout(timeout: kotlin.time.Duration) {
        partitionHandoffTimeoutNanos = timeout.inWholeNanoseconds
    }

    override fun configureProcessingCancellationTimeout(timeout: kotlin.time.Duration) {
        processingCancellationTimeoutNanos = timeout.inWholeNanoseconds
    }

    override fun configureShutdownDrainTimeout(timeout: kotlin.time.Duration) {
        shutdownDrainTimeoutNanos = timeout.inWholeNanoseconds
    }

    override fun configureRecovery(timeout: kotlin.time.Duration, retryBackoff: kotlin.time.Duration) {
        recoveryTimeoutNanos = timeout.inWholeNanoseconds
        recoveryRetryBackoffMillis = retryBackoff.inWholeMilliseconds.coerceAtLeast(1L)
    }

    override suspend fun releaseResources() {
        if (!started && !readinessSignal.isCompleted) {
            readinessSignal.completeExceptionally(
                CancellationException("Kafka consumer #$id stopped before start")
            )
        }
        if (resourceReleaseStarted.compareAndSet(false, true)) {
            try {
                withContext(NonCancellable) {
                    try {
                        lifecycleJob.complete()
                        lifecycleJob.join()
                    } finally {
                        dispatcher.close()
                    }
                }
                resourceReleaseCompletion.complete(Unit)
            } catch (error: Throwable) {
                resourceReleaseCompletion.completeExceptionally(error)
                throw error
            }
        } else {
            resourceReleaseCompletion.await()
        }
    }

    private suspend fun runLoop() {
        running = true
        try {
            while (!shutdownRequested) {
                var consumer: KafkaConsumer<K, V>? = null
                var kafkaClientMetricsBound = false
                try {
                    if (recoveryDeadlineNanos == null) recoveringLostAssignment = false
                    if (recoveringLostAssignment) {
                        ensureRecoveryTimeRemaining("before creating a Kafka client")
                        metrics.onRecoveryAttempt()
                    }
                    consumer = kafkaConsumerFactory(consumerProperties)
                    consumerRef = consumer
                    metrics.bindKafkaClientMetrics(id, consumer)
                    kafkaClientMetricsBound = true
                    subscribe(consumer)
                    consumerLoop(consumer)
                    break
                } catch (_: LostAssignmentException) {
                    if (shutdownRequested) break
                    // The old generation was closed before this point. Recreate the non-thread-safe
                    // Kafka client rather than requiring the application to call start() again.
                    ensureRecoveryDeadline()
                    delayRecoveryBackoff()
                } catch (error: Throwable) {
                    if (error.hasCause<PartitionHandoffTimeoutException>() || error.hasCause<RecoveryTimeoutException>() ||
                        !recoveringLostAssignment || error is CancellationException || error.isFatalKafkaError()
                    ) {
                        throw error
                    }
                    ensureRecoveryDeadline()
                    log.warn("Kafka consumer #$id recovery attempt failed; retrying", error)
                    delayRecoveryBackoff()
                } finally {
                    consumerRef = null
                    withContext(NonCancellable) {
                        try {
                            if (kafkaClientMetricsBound) metrics.unbindKafkaClientMetrics(id)
                        } finally {
                            try {
                                if (forceCloseOnExit.get()) {
                                    consumer?.close(Duration.ZERO)
                                } else if (recoveringLostAssignment) {
                                    consumer?.close(remainingRecoveryCloseTimeout())
                                } else {
                                    consumer?.close()
                                }
                            } catch (_: Exception) { }
                            finally {
                                clearBackpressurePauses()
                                assignedPartitions.forEach { state ->
                                    state.revoke()
                                    if (processingMode.isFreshnessFirst()) {
                                        state.lease.end(RecordHandoffReason.CONSUMER_FAILED)
                                    }
                                    metrics.unbindPartitionMetrics(id, state)
                                }
                                assignedPartitions.clear()
                                refreshAssignedPartitionSnapshot()
                            }
                        }
                    }
                }
            }
        } catch (error: Throwable) {
            readinessSignal.completeExceptionally(error)
            throw error
        } finally {
            if (recoveringLostAssignment) finishRecovery(LifecycleOutcome.FAILURE)
            running = false
            assignedPartitionSnapshot = emptyList()
            // A terminal loop failure cannot perform the graceful drain handshake,
            // but it is already safe for the owner to join the completed job.
            readyForShutdownSignal.complete(Unit)
            finalizedShutdownSignal.complete(Unit)
            if (!readinessSignal.isCompleted) {
                readinessSignal.completeExceptionally(
                    CancellationException("Kafka consumer #$id stopped before assignment readiness")
                )
            }
        }
    }

    private fun subscribe(consumer: KafkaConsumer<K, V>) {
        if (fixedAssignment != null) {
            val partitions = fixedAssignment.keys
            consumer.assign(partitions)
            partitions.forEach { partition -> consumer.seek(partition, fixedAssignment.getValue(partition)) }
            // Force Kafka to validate the assignment and every seek before protocol readiness.
            partitions.forEach(consumer::position)
            handleFixedPartitionsAssigned(partitions, fixedAssignment)
        } else if (topicsPattern != null) {
            consumer.subscribe(topicsPattern, createRebalanceListener(consumer, processingMode))
        } else {
            consumer.subscribe(topics, createRebalanceListener(consumer, processingMode))
        }
    }

    /** Registers an explicitly assigned partition at its configured start offset. */
    private fun handleFixedPartitionsAssigned(
        partitions: Set<TopicPartition>,
        startOffsets: Map<TopicPartition, Long>
    ) {
        val assignedPartitionStates = registerAssignments(partitions)
        assignedPartitionStates.forEach { state ->
            state.init(startOffsets.getValue(state.topicPartition), forceReset = true, positionCommitted = false)
            metrics.bindPartitionMetrics(id, state)
        }
        refreshAssignedPartitionSnapshot()
        readinessSignal.complete(Unit)
    }

    /**
     * Rebalance listener selection.
     *
     * Every mode maintains assignment state and commits on orderly revoke.
     */
    private fun createRebalanceListener(
        consumer: KafkaConsumer<K, V>,
        processingMode: ProcessingMode
    ): ConsumerRebalanceListener = atLeastOnceRebalanceListener(consumer)

    private fun atLeastOnceRebalanceListener(consumer: KafkaConsumer<K, V>): ConsumerRebalanceListener =
        object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) =
                handlePartitionsRevoked(consumer, partitions)

            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) =
                handlePartitionsAssigned(consumer, partitions)

            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                handlePartitionsLost(partitions)
                throw LostAssignmentException()
            }
        }

    /**
     * Rebalance callback: partitions are being revoked from this consumer.
     *
     * Responsibilities:
     * - Remove revoked partitions from [assignedPartitions].
     * - Confirm the mode-specific offsets for those partitions before completing the handoff.
     *
     * Rationale:
     * - Committing on revoke reduces duplicate processing after rebalance.
     * - The commit is best-effort; in failure scenarios Kafka may re-deliver.
     */
    private fun handlePartitionsRevoked(
        consumer: KafkaConsumer<K, V>,
        partitions: Collection<TopicPartition>
    ) {
        val startedAt = System.nanoTime()
        var outcome = LifecycleOutcome.SUCCESS
        val revokedPartitionStates = revokeAssignedPartitions(partitions)
        try {
            // A worker either registered before admission closed and is awaited below, or cannot start.
            discardStashedRecords(partitions)
            val deadline = System.nanoTime() + partitionHandoffTimeoutNanos
            if (revokedPartitionStates.any { !it.awaitPipelines(deadline) }) {
                throw PartitionHandoffTimeoutException("Timed out waiting for revoked partitions: $partitions")
            }
            val result = commitOffsets(
                consumer = consumer,
                partitionStates = revokedPartitionStates,
                forceMetadata = processingMode.tracksProcessedOffsets(),
                deadlineNanos = deadline
            )
            if (result == CommitAttemptResult.FAILED) {
                throw PartitionHandoffCommitException("Final commit failed for revoked partitions: $partitions")
            }
            revokedPartitionStates.forEach {
                metrics.unbindPartitionMetrics(id, it)
            }
        } catch (error: Throwable) {
            outcome = if (error.hasCause<PartitionHandoffTimeoutException>()) {
                LifecycleOutcome.TIMEOUT
            } else {
                LifecycleOutcome.FAILURE
            }
            throw error
        } finally {
            if (processingMode.isFreshnessFirst()) {
                val reason = if (outcome == LifecycleOutcome.SUCCESS) {
                    RecordHandoffReason.ASSIGNMENT_ENDED
                } else {
                    RecordHandoffReason.CONSUMER_FAILED
                }
                revokedPartitionStates.forEach { it.lease.end(reason) }
            }
            metrics.onPartitionHandoff(System.nanoTime() - startedAt, outcome)
        }
    }

    private fun handlePartitionsLost(partitions: Collection<TopicPartition>) {
        val lostStates = revokeAssignedPartitions(partitions)
        if (processingMode.isFreshnessFirst()) {
            lostStates.forEach { it.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED) }
        }
        discardStashedRecords(partitions)
        startRecovery("partitions lost: ${partitions.joinToString()}")
        recoveryDeadlineNanos = System.nanoTime() + recoveryTimeoutNanos
        partitionStateRegistry.cancelActive(lostStates.mapTo(mutableSetOf()) { it.lease })
        val deadline = System.nanoTime() + processingCancellationTimeoutNanos
        if (lostStates.any { !it.awaitPipelines(deadline) }) {
            throw PartitionHandoffTimeoutException("Timed out waiting for lost partitions: $partitions")
        }
        // Never commit a lost generation. Kafka will re-deliver from the authoritative group offset.
        lostStates.forEach { metrics.unbindPartitionMetrics(id, it) }
    }

    private fun revokeAssignedPartitions(partitions: Collection<TopicPartition>): Set<PartitionState> {
        val requested = partitions.toSet()
        clearBackpressurePauses(requested)
        val revoked = assignedPartitions.filterTo(mutableSetOf()) { it.topicPartition in requested }
        revoked.forEach { it.revoke() }
        assignedPartitions.removeAll(revoked)
        refreshAssignedPartitionSnapshot()
        return revoked
    }

    private fun registerAssignments(partitions: Collection<TopicPartition>): List<PartitionState> {
        revokeAssignedPartitions(partitions).forEach { previous ->
            if (processingMode.isFreshnessFirst()) {
                previous.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
            }
            metrics.unbindPartitionMetrics(id, previous)
        }
        return partitionStateRegistry.onPartitionsAssigned(partitions).also { assignedPartitions += it }
    }

    /**
     * Rebalance callback: partitions were assigned to this consumer.
     *
     * Responsibilities:
     * - Register assigned partitions in [PartitionRegistry].
     * - Initialize each partition's offset tracker from committed metadata when available.
     * - Fall back to the committed/assigned Kafka position when CKC metadata is absent or invalid.
     */
    private fun handlePartitionsAssigned(
        consumer: KafkaConsumer<K, V>,
        partitions: Collection<TopicPartition>
    ) {
        val assignedPartitionStates = registerAssignments(partitions)
        if (partitions.isEmpty()) {
            if (recoveringLostAssignment) finishRecovery(LifecycleOutcome.SUCCESS)
            refreshAssignedPartitionSnapshot()
            readinessSignal.complete(Unit)
            return
        }
        val recoveryCallTimeout = remainingRecoveryCallTimeout()
        val committedOffsets = if (recoveryCallTimeout == null) {
            consumer.committed(partitions.toSet())
        } else {
            consumer.committed(partitions.toSet(), recoveryCallTimeout)
        }
        assignedPartitionStates.forEach {
            val committed = committedOffsets[it.topicPartition]
            if (committed == null) {
                val positionTimeout = remainingRecoveryCallTimeout()
                val position = if (positionTimeout == null) {
                    consumer.position(it.topicPartition)
                } else {
                    consumer.position(it.topicPartition, positionTimeout)
                }
                it.init(position, forceReset = true, positionCommitted = false)
            } else if (processingMode.tracksProcessedOffsets()) {
                initPartitionState(it, committed)
            } else {
                it.init(committed.offset(), forceReset = true)
            }
            metrics.bindPartitionMetrics(id, it)
        }
        if (globalPauseActive || shutdownRequested) {
            try {
                consumer.pause(partitions.toSet())
                recordBackpressurePauses(partitions)
            } catch (e: Exception) {
                log.warn("Error applying active pause to newly assigned partitions in manager #$id", e)
            }
        }
        if (recoveringLostAssignment) finishRecovery(LifecycleOutcome.SUCCESS)
        refreshAssignedPartitionSnapshot()
        readinessSignal.complete(Unit)
    }

    private fun remainingRecoveryCallTimeout(): Duration? {
        if (!recoveringLostAssignment) return null
        val deadline = recoveryDeadlineNanos
            ?: throw RecoveryTimeoutException("Kafka consumer #$id has no active recovery deadline")
        val remaining = deadline - System.nanoTime()
        if (remaining <= 0L) {
            throw RecoveryTimeoutException("Kafka consumer #$id exceeded the recovery deadline during assignment")
        }
        return Duration.ofNanos(remaining)
    }

    // One absolute deadline belongs to the whole recovery cycle; retries must never refresh it.
    private fun ensureRecoveryDeadline(): Long = recoveryDeadlineNanos
        ?: (System.nanoTime() + recoveryTimeoutNanos).also { recoveryDeadlineNanos = it }

    private fun ensureRecoveryTimeRemaining(operation: String): Long {
        val remaining = ensureRecoveryDeadline() - System.nanoTime()
        if (remaining <= 0L) {
            throw RecoveryTimeoutException("Kafka consumer #$id exceeded the recovery deadline $operation")
        }
        return remaining
    }

    private suspend fun delayRecoveryBackoff() {
        val remaining = ensureRecoveryTimeRemaining("before retry backoff")
        val backoffNanos = recoveryRetryBackoffMillis * 1_000_000L
        delay(minOf(remaining, backoffNanos).nanoseconds)
        ensureRecoveryTimeRemaining("during retry backoff")
    }

    private fun remainingRecoveryCloseTimeout(): Duration {
        val deadline = recoveryDeadlineNanos ?: return Duration.ZERO
        return Duration.ofNanos((deadline - System.nanoTime()).coerceAtLeast(0L))
    }

    private fun startRecovery(reason: String) {
        recoveringLostAssignment = true
        lastRecoveryReason = reason
        recoveryStartedNanos = System.nanoTime()
        if (!recoveryMetricActive) {
            recoveryMetricActive = true
            metrics.onRecoveryStateChanged(true)
        }
    }

    private fun finishRecovery(outcome: LifecycleOutcome) {
        val startedAt = recoveryStartedNanos
        if (startedAt != null) {
            metrics.onRecoveryCompleted(System.nanoTime() - startedAt, outcome)
        }
        if (recoveryMetricActive) {
            recoveryMetricActive = false
            metrics.onRecoveryStateChanged(false)
        }
        recoveringLostAssignment = false
        recoveryDeadlineNanos = null
        recoveryStartedNanos = null
    }

    private fun refreshAssignedPartitionSnapshot() {
        assignedPartitionSnapshot = assignedPartitions
            .map { AssignedPartitionSnapshot(it.topic, it.partition) }
            .sortedWith(compareBy(AssignedPartitionSnapshot::topic, AssignedPartitionSnapshot::partition))
    }

    private fun initPartitionState(
        partitionState: PartitionState,
        committed: OffsetAndMetadata
    ) {
        val metadata = committed.metadata()
        if (metadata.isNullOrEmpty()) {
            partitionState.init(committed.offset(), forceReset = true)
            return
        }
        try {
            partitionState.init(
                committedOffset = committed.offset(),
                snapshot = OffsetTrackerMetadata.decode(
                    metadata = metadata,
                    context = metadataContext(partitionState.topicPartition, committed.offset()),
                    maxCapacityBits = partitionState.maxTrackedOffsetsPerPartition
                ),
                forceReset = true
            )
        } catch (e: Exception) {
            log.warn(
                "Kafka consumer #$id: failed to restore offset metadata for ${partitionState.topicPartition}",
                e
            )
            partitionState.init(committed.offset(), forceReset = true)
        }
    }

    private suspend fun consumerLoop(consumer: KafkaConsumer<K, V>) = try {
        when (processingMode) {
            ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
            ProcessingMode.AT_LEAST_ONCE_KEY_ORDERING,
            ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING -> consumerLoopAtLeastOnceUnordered(consumer)
            ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
            ProcessingMode.FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY -> consumerLoopFreshnessFirst(consumer)
        }
    } catch (_: CancellationException) {
        log.info("Kafka consumer loop #$id cancelled")
    } catch (ex: Throwable) {
        log.error("Kafka consumer loop #$id failed", ex)
        throw ex
    } finally {
        if (shutdownRequested && !recoveringLostAssignment) {
            // Final commit happens only after the owner has drained workers. At-least-once modes
            // preserve tracker metadata; freshness-first modes commit their accepted frontier.
            val result = commitOffsets(
                consumer = consumer,
                partitionStates = assignedPartitions,
                forceMetadata = processingMode.tracksProcessedOffsets(),
                deadlineNanos = shutdownDeadlineNanos
            )
            if (result == CommitAttemptResult.FAILED) {
                throw IllegalStateException("Final offset commit failed for Kafka consumer #$id")
            }
            assignedPartitions.forEach {
                it.revoke()
                if (processingMode.isFreshnessFirst()) {
                    it.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
                }
                metrics.unbindPartitionMetrics(id, it)
            }
            assignedPartitions.clear()
            clearBackpressurePauses()
        }
    }

    /** Commit the mode-specific ready position for every partition. */
    private fun commitOffsets(
        consumer: KafkaConsumer<K, V>,
        partitionStates: Set<PartitionState>,
        forceMetadata: Boolean = false,
        deadlineNanos: Long? = null
    ): CommitAttemptResult {
        val offsets = mutableMapOf<TopicPartition, OffsetAndMetadata>()
        val commitDataByPartition = mutableMapOf<PartitionState, OffsetCommitData>()
        val oversizedPartitions = mutableSetOf<TopicPartition>()
        for (partitionState in partitionStates) {
            // A different poll loop can already own this partition when a callback arrives late.
            if (partitionStateRegistry.partitionStateFor(partitionState.topicPartition) !== partitionState) continue
            val commitData = if (processingMode.tracksProcessedOffsets()) {
                partitionState.advanceAndGetCommitData(forceMetadata)
            } else {
                partitionState.getAcceptedCommitData()
            }
            if (commitData != null) {
                val kafkaOffset = commitData.offset + 1
                val snapshot = commitData.offsetTrackerSnapshot
                val metadata = if (snapshot == null) {
                    null
                } else {
                    val encodedMetadata = OffsetTrackerMetadata.encode(
                        snapshot = snapshot,
                        context = metadataContext(partitionState.topicPartition, kafkaOffset)
                    )
                    metrics.onOffsetCommitMetadataEncoded(encodedMetadata.toCommitMetadataStats(partitionState.topic))
                    if (encodedMetadata.metadata == null) {
                        partitionState.recordOversizedSnapshot(commitData)
                        // Keep the existing metadata when we cannot replace it at this offset.
                        if (commitData.offset == partitionState.lastCommittedOffset) continue
                        oversizedPartitions += partitionState.topicPartition
                    }
                    encodedMetadata.metadata
                }
                commitDataByPartition[partitionState] = commitData
                offsets[partitionState.topicPartition] = if (metadata == null) {
                    OffsetAndMetadata(kafkaOffset)
                } else {
                    OffsetAndMetadata(kafkaOffset, metadata)
                }
            }
        }
        // A final commit has no later periodic attempt. Give the first recovery position one retry.
        var finalRetryAvailable = deadlineNanos != null
        fun canRetryFinalCommit(): Boolean = finalRetryAvailable && commitDataByPartition.keys.any {
            it.lastCommittedOffset == null && it.topicPartition in oversizedPartitions
        }
        fun stillOwnsCommitPartitions(): Boolean = commitDataByPartition.keys.all {
            partitionStateRegistry.partitionStateFor(it.topicPartition) === it
        }
        while (true) {
            var lookupFailed = false
            if (oversizedPartitions.isNotEmpty()) {
                // A failed commitSync can still have saved a snapshot on the broker.
                val remainingNanos = deadlineNanos?.minus(System.nanoTime())
                if (remainingNanos != null && remainingNanos <= 0L) return CommitAttemptResult.FAILED
                val partitions = oversizedPartitions.toSet()
                val committedOffsets = try {
                    if (remainingNanos == null) {
                        consumer.committed(partitions)
                    } else {
                        consumer.committed(partitions, Duration.ofNanos(remainingNanos))
                    }
                } catch (e: Exception) {
                    log.warn("Error checking committed offsets before omitting metadata in manager #$id", e)
                    null
                }
                if (!stillOwnsCommitPartitions()) return CommitAttemptResult.FAILED
                lookupFailed = committedOffsets == null
                if (committedOffsets != null) {
                    val entries = commitDataByPartition.iterator()
                    while (entries.hasNext()) {
                        val (partitionState, commitData) = entries.next()
                        val partition = partitionState.topicPartition
                        if (partition !in oversizedPartitions) continue
                        val savedOffset = committedOffsets[partition]?.offset() ?: continue
                        val targetOffset = offsets.getValue(partition).offset()
                        if (savedOffset < targetOffset) continue
                        if (savedOffset == targetOffset) partitionState.markCommitted(commitData.offset)
                        offsets.remove(partition)
                        oversizedPartitions.remove(partition)
                        entries.remove()
                    }
                }
            }
            val readyOffsets = if (lookupFailed) offsets.filterKeys { it !in oversizedPartitions } else offsets
            if (readyOffsets.isNotEmpty()) {
                val readyCommitData = if (lookupFailed) {
                    commitDataByPartition.filterKeys { it.topicPartition in readyOffsets }
                } else {
                    commitDataByPartition
                }
                if (submitOffsets(consumer, readyOffsets, readyCommitData, deadlineNanos)) {
                    if (!lookupFailed) return CommitAttemptResult.SUCCEEDED
                    // Retry only the deferred positions. Kafka already confirmed the other snapshots.
                    offsets.keys.removeAll(readyOffsets.keys)
                    commitDataByPartition.keys.removeAll(readyCommitData.keys)
                }
            } else if (!lookupFailed) {
                return CommitAttemptResult.NO_OFFSETS
            }

            if (!canRetryFinalCommit() || !stillOwnsCommitPartitions()) return CommitAttemptResult.FAILED
            finalRetryAvailable = false
        }
    }

    private fun submitOffsets(
        consumer: KafkaConsumer<K, V>,
        offsets: Map<TopicPartition, OffsetAndMetadata>,
        commitDataByPartition: Map<PartitionState, OffsetCommitData>,
        deadlineNanos: Long?
    ): Boolean {
        val offsetsCount = commitDataByPartition.values.sumOf { it.advancedOffsetsCount }
        val startedAt = System.nanoTime()
        val remainingNanos = deadlineNanos?.minus(startedAt)
        if (remainingNanos != null && remainingNanos <= 0L) return false
        lastCommitAttemptEpochMillis = System.currentTimeMillis()
        try {
            if (remainingNanos == null) {
                consumer.commitSync(offsets)
            } else {
                consumer.commitSync(offsets, Duration.ofNanos(remainingNanos))
            }
            commitDataByPartition.forEach { (partitionState, commitData) ->
                partitionState.markCommitted(
                    commitData,
                    metadataIncluded = offsets.getValue(partitionState.topicPartition).metadata().isNotEmpty()
                )
            }
            lastCommitSucceeded = true
            metrics.onCommit(offsets.size, offsetsCount, System.nanoTime() - startedAt, true)
            return true
        } catch (e: Exception) {
            lastCommitSucceeded = false
            metrics.onCommit(offsets.size, offsetsCount, System.nanoTime() - startedAt, false)
            log.warn("Error committing offsets in manager #$id", e)
            return false
        }
    }

    private fun metadataContext(
        topicPartition: TopicPartition,
        committedOffset: Long
    ): OffsetTrackerMetadataContext =
        OffsetTrackerMetadataContext(
            groupId = consumerGroupId,
            topicPartition = topicPartition,
            committedOffset = committedOffset
        )

    /**
     * Tracked at-least-once mode loop.
     *
     * Key properties:
     * - Dispatch to workers via `trySend()` (never suspends poll thread).
     * - When downstream is saturated, pause partitions and spill into bounded stash.
     * - Resume only after stash is fully drained.
     *
     * State machine overview:
     *
     * ACTIVE
     *   ├─(channel full)→ PAUSED
     *   └─(shutdown requested)→ DRAINING_TAIL
     *
     * PAUSED
     *   ├─(stash drained)→ ACTIVE
     *   └─(shutdown requested)→ DRAINING_TAIL
     *
     * DRAINING_TAIL
     *   └─(stash drained AND poll returns empty)→ TAIL_DRAINED
     */
    private suspend fun consumerLoopAtLeastOnceUnordered(consumer: KafkaConsumer<K, V>) {

        val maxPollRecords = consumerConfigAdapter.getInt(MAX_POLL_RECORDS_CONFIG)!!

        // One poll batch may arrive after the retained half fills, so keep an explicit full-batch reserve.
        val stashCapacity = Math.multiplyExact(maxPollRecords, 2)
        val stash = ArrayDeque<ConsumerRecord<K, V>>(stashCapacity)
        val unobservedRecords = Collections.newSetFromMap(IdentityHashMap<ConsumerRecord<K, V>, Boolean>())
        val trackerBlockedRecords = Collections.newSetFromMap(IdentityHashMap<ConsumerRecord<K, V>, Boolean>())
        val trackerPausedPartitions = mutableSetOf<TopicPartition>()
        activeStash = stash
        activeUnobservedRecords = unobservedRecords
        activeTrackerBlockedRecords = trackerBlockedRecords
        activeTrackerPausedPartitions = trackerPausedPartitions

        // Time remains the low-traffic fallback; the record threshold can trigger an earlier commit.
        var lastCommitAt = System.currentTimeMillis()
        var state = State.ACTIVE
        globalPauseActive = false

        try {
            while (currentCoroutineContext().isActive) {

            if (recoveringLostAssignment) {
                val deadline = recoveryDeadlineNanos
                if (deadline != null && System.nanoTime() >= deadline) {
                    throw RecoveryTimeoutException("Kafka consumer #$id did not receive an assignment before the recovery deadline")
                }
            }

            if (state == State.TAIL_DRAINED && finalizationRequested) {
                break
            }

            /**
             * Shutdown gate:
             * - On first observation of shutdownRequested, stop intake and pause partitions.
             * - Continue looping to drain local tail.
             */
            if (shutdownRequested && !state.shuttingDown) {
                state = State.DRAINING_TAIL
                pause(consumer, recordBackpressureMetric = false)
            }

            val completedRecords = countPendingCommitRecords()
            val now = System.currentTimeMillis()
            val intervalReached = now - lastCommitAt >= commitIntervalMs
            val recordsThresholdReached = completedRecords >= commitRecordsThreshold.toLong()
            if (intervalReached || recordsThresholdReached) {
                commitOffsets(consumer, assignedPartitions)
                lastCommitAt = now
            }

            val records = pollRecords(consumer, state)
            val iterator = records.iterator()

            /**
             * In ACTIVE state we attempt immediate dispatch.
             * If channel is full, we transition to PAUSED and start stashing.
             */
            if (state == State.ACTIVE) {
                while (iterator.hasNext()) {
                    val record = iterator.next()
                    if (!observeRecordOffset(record)) {
                        stash.addBounded(record, stashCapacity)
                        unobservedRecords += record
                        trackerBlockedRecords += record
                        pausePartition(consumer, record.topicPartition(), trackerPausedPartitions)
                        continue
                    }
                    val accepted = recordSink.tryEmit(record)

                    if (!accepted) {
                        // Processing runtime saturated -> pause Kafka and stash the rest of this poll batch.
                        state = State.PAUSED
                        stash.addBounded(record, stashCapacity)
                        pause(consumer)
                        break
                    }
                }
            }

            // Always stash the remainder of the current poll batch.
            while (iterator.hasNext()) {
                val record = iterator.next()
                stash.addBounded(record, stashCapacity)
                unobservedRecords += record
            }

            /**
             * Drain attempt:
             * If we can flush the entire stash, we can resume intake (or complete shutdown).
             */
            val queueAvailable = drainStash(
                consumer,
                stash,
                unobservedRecords,
                trackerBlockedRecords,
                trackerPausedPartitions
            )
            if (!queueAvailable && state == State.ACTIVE) {
                state = State.PAUSED
                pause(consumer)
            }
            if (stash.size > maxPollRecords && state == State.ACTIVE) {
                state = State.PAUSED
                pause(consumer)
            }
            when (state) {
                State.PAUSED -> if (queueAvailable && stash.size <= maxPollRecords) {
                    state = State.ACTIVE
                    resumeTrackerPartitions(
                        consumer,
                        trackerPausedPartitions,
                        trackerBlockedRecords,
                        invokeKafka = false
                    )
                    resume(consumer, trackerPausedPartitions)
                }
                State.DRAINING_TAIL -> if (queueAvailable && stash.isEmpty() && records.isEmpty) {
                    state = State.TAIL_DRAINED
                    readyForShutdownSignal.complete(Unit)
                }
                State.ACTIVE -> resumeTrackerPartitions(consumer, trackerPausedPartitions, trackerBlockedRecords)
                State.TAIL_DRAINED -> Unit
            }
            }
        } finally {
            activeStash = null
            activeUnobservedRecords = null
            activeTrackerBlockedRecords = null
            activeTrackerPausedPartitions = null
        }
    }

    /** Marks offsets Kafka skipped before a record while leaving the delivered record pending for a worker. */
    private fun observeRecordOffset(record: ConsumerRecord<K, V>): Boolean {
        return partitionStateRegistry.observe(
            record,
            observeOffset = processingMode.tracksProcessedOffsets(),
            acceptOffset = processingMode.isFreshnessFirst(),
            state = partitionStateRegistry.partitionStateFor(record)?.takeIf { it in assignedPartitions }
        ) != null
    }

    private fun countPendingCommitRecords(): Long {
        var total = 0L
        for (partitionState in assignedPartitions) {
            val pending = if (processingMode.tracksProcessedOffsets()) {
                if (partitionStateRegistry.partitionStateFor(partitionState.topicPartition) !== partitionState) continue
                partitionState.advanceAndCountRecordsSinceCommitAttempt()
            } else {
                partitionState.acceptedRecordsPendingCommit()
            }
            total = if (Long.MAX_VALUE - total < pending) Long.MAX_VALUE else total + pending
        }
        return total
    }

    /**
     * poll wrapper:
     * - In PAUSED/draining states poll timeout is zero; add a delay on empty to avoid busy spin.
     * - WakeupException is expected during shutdown; translate to an empty batch.
     */
    private suspend fun pollRecords(
        consumer: KafkaConsumer<K, V>,
        state: State
    ): ConsumerRecords<K, V> {
        return try {
            val startedAt = System.nanoTime()
            val records = consumer.poll(state.pollTimeout)
            lastPollEpochMillis = System.currentTimeMillis()
            lastPollRecordCount = records.count()
            metrics.onPoll(records.count(), System.nanoTime() - startedAt)
            if (state.pollTimeout == Duration.ZERO && records.isEmpty) {
                delay(State.ACTIVE.pollTimeout.toKotlinDuration())
            }
            records
        } catch (_: WakeupException) {
            ConsumerRecords<K, V>(emptyMap())
        }
    }

    /** Drain stash to processing runtime; returns true if fully drained. */
    private fun drainStash(
        consumer: KafkaConsumer<K, V>,
        stash: ArrayDeque<ConsumerRecord<K, V>>,
        unobservedRecords: MutableSet<ConsumerRecord<K, V>>,
        trackerBlockedRecords: MutableSet<ConsumerRecord<K, V>>,
        trackerPausedPartitions: MutableSet<TopicPartition>
    ): Boolean {
        repeat(stash.size) {
            val record = stash.removeFirst()
            if (record in unobservedRecords) {
                if (!observeRecordOffset(record)) {
                    trackerBlockedRecords += record
                    pausePartition(consumer, record.topicPartition(), trackerPausedPartitions)
                    stash.addLast(record)
                    return@repeat
                }
                unobservedRecords.remove(record)
                trackerBlockedRecords.remove(record)
            }
            if (!recordSink.tryEmit(record)) {
                stash.addFirst(record)
                return false
            }
        }
        return true
    }

    private fun ConsumerRecord<K, V>.topicPartition() = TopicPartition(topic(), partition())

    private fun ArrayDeque<ConsumerRecord<K, V>>.addBounded(
        record: ConsumerRecord<K, V>,
        capacity: Int
    ) {
        check(size < capacity) { "Poll-loop stash exceeded its bounded capacity of $capacity records" }
        addLast(record)
        maximumObservedStashSize = maxOf(maximumObservedStashSize, size)
    }

    private fun pausePartition(
        consumer: KafkaConsumer<K, V>,
        partition: TopicPartition,
        trackerPausedPartitions: MutableSet<TopicPartition>
    ) {
        if (!trackerPausedPartitions.add(partition)) return
        try {
            consumer.pause(setOf(partition))
            recordBackpressurePauses(setOf(partition))
            metrics.onBackpressurePauseResume(BackpressureAction.PAUSE, 1)
        } catch (e: Exception) {
            trackerPausedPartitions.remove(partition)
            log.warn("Error pausing partition $partition in manager #$id", e)
        }
    }

    private fun resumeTrackerPartitions(
        consumer: KafkaConsumer<K, V>,
        trackerPausedPartitions: MutableSet<TopicPartition>,
        trackerBlockedRecords: Set<ConsumerRecord<K, V>>,
        invokeKafka: Boolean = true
    ) {
        val stillBlocked = trackerBlockedRecords.mapTo(mutableSetOf()) { it.topicPartition() }
        val resumable = trackerPausedPartitions - stillBlocked
        if (resumable.isEmpty()) return
        if (!invokeKafka) {
            trackerPausedPartitions.removeAll(resumable)
            return
        }
        try {
            consumer.resume(resumable)
            clearBackpressurePauses(resumable)
            trackerPausedPartitions.removeAll(resumable)
            metrics.onBackpressurePauseResume(BackpressureAction.RESUME, resumable.size)
        } catch (e: Exception) {
            log.warn("Error resuming tracker-limited partitions in manager #$id", e)
        }
    }

    private fun discardStashedRecords(partitions: Collection<TopicPartition>) {
        val revoked = partitions.toHashSet()
        val stash = activeStash ?: return
        val retained = stash.filterTo(ArrayDeque()) { record ->
            val discard = TopicPartition(record.topic(), record.partition()) in revoked
            if (discard) {
                discardPolledRecord(record, RecordHandoffReason.ASSIGNMENT_ENDED)
                activeUnobservedRecords?.remove(record)
                activeTrackerBlockedRecords?.remove(record)
            }
            !discard
        }
        stash.clear()
        stash.addAll(retained)
        activeTrackerPausedPartitions?.removeAll(revoked)
    }

    private fun discardPolledRecord(record: ConsumerRecord<K, V>, handoffReason: RecordHandoffReason) {
        if (recordSink.discardIfFiltered(record)) return
        if (processingMode.isFreshnessFirst()) {
            partitionStateRegistry.reportFreshnessAssignmentEnd(record, handoffReason) { reason ->
                metrics.onFreshnessAssignmentEnd(record, reason)
            }
        } else {
            metrics.onRecordHandedOff(record, handoffReason)
        }
        partitionStateRegistry.discard(record)
    }

    /** Pause all assigned partitions (best-effort). */
    private fun pause(
        consumer: KafkaConsumer<K, V>,
        recordBackpressureMetric: Boolean = true
    ) {
        globalPauseActive = true
        if (!recordBackpressureMetric) clearBackpressurePauses()
        try {
            val assigned = consumer.assignment()
            if (assigned.isNotEmpty()) {
                consumer.pause(assigned)
                if (recordBackpressureMetric) {
                    recordBackpressurePauses(assigned)
                    metrics.onBackpressurePauseResume(BackpressureAction.PAUSE, assigned.size)
                }
            }
        } catch (e: Exception) {
            log.warn("Error pausing consumer in manager #$id", e)
        }
    }

    /** Resume all assigned partitions (best-effort). */
    private fun resume(consumer: KafkaConsumer<K, V>, excluded: Set<TopicPartition> = emptySet()) {
        try {
            val resumable = consumer.assignment() - excluded
            if (resumable.isNotEmpty()) {
                consumer.resume(resumable)
                clearBackpressurePauses(resumable)
                metrics.onBackpressurePauseResume(BackpressureAction.RESUME, resumable.size)
            }
            globalPauseActive = false
        } catch (e: Exception) {
            log.warn("Error resuming consumer in manager #$id", e)
        }
    }

    private fun recordBackpressurePauses(partitions: Collection<TopicPartition>) {
        val observer = partitionStateRegistry.backpressureObserver ?: return
        if (shutdownRequested || partitions.isEmpty()) return
        backpressurePausedPartitions.addAll(partitions)
        observer.onPaused(id, partitions.toSet())
    }

    private fun clearBackpressurePauses(partitions: Set<TopicPartition> = backpressurePausedPartitions.toSet()) {
        val removed = partitions.filterTo(mutableSetOf()) { backpressurePausedPartitions.remove(it) }
        if (removed.isNotEmpty()) partitionStateRegistry.backpressureObserver?.onResumed(id, removed)
    }

    /**
     * Freshness-first modes:
     * - Dispatches into a runtime that may intentionally replace or drop pending records.
     * - Retains a bounded poll tail when an auxiliary admission gate applies backpressure.
     * - Explicitly commits the latest accepted offsets by time or record count.
     */
    private suspend fun consumerLoopFreshnessFirst(consumer: KafkaConsumer<K, V>) {
        val maxPollRecords = consumerConfigAdapter.getInt(MAX_POLL_RECORDS_CONFIG)!!
        val stashCapacity = Math.multiplyExact(maxPollRecords, 2)
        val stash = ArrayDeque<ConsumerRecord<K, V>>(stashCapacity)
        val unobservedRecords = Collections.newSetFromMap(
            IdentityHashMap<ConsumerRecord<K, V>, Boolean>()
        )
        val trackerBlockedRecords = Collections.newSetFromMap(
            IdentityHashMap<ConsumerRecord<K, V>, Boolean>()
        )
        val trackerPausedPartitions = mutableSetOf<TopicPartition>()
        activeStash = stash
        activeUnobservedRecords = unobservedRecords
        activeTrackerBlockedRecords = trackerBlockedRecords
        activeTrackerPausedPartitions = trackerPausedPartitions

        var lastCommitAt = System.currentTimeMillis()
        var pendingRecordsAtLastAttempt = 0L
        var state = State.ACTIVE
        globalPauseActive = false
        try {
            while (currentCoroutineContext().isActive) {
                if (recoveringLostAssignment) {
                    val deadline = recoveryDeadlineNanos
                    if (deadline != null && System.nanoTime() >= deadline) {
                        throw RecoveryTimeoutException(
                            "Kafka consumer #$id did not receive an assignment before the recovery deadline"
                        )
                    }
                }
                if (shutdownRequested) {
                    if (!shutdownPaused) {
                        pause(consumer, recordBackpressureMetric = false)
                        shutdownPaused = true
                    }
                    while (stash.isNotEmpty()) {
                        val record = stash.removeFirst()
                        unobservedRecords.remove(record)
                        discardPolledRecord(record, RecordHandoffReason.ASSIGNMENT_ENDED)
                    }
                    readyForShutdownSignal.complete(Unit)
                    // Keep the group member/client alive while the runtime drains accepted records.
                    // No new records are admitted once shutdown starts.
                    if (finalizationRequested) break
                    pollRecords(consumer, State.DRAINING_TAIL).forEach { record ->
                        discardPolledRecord(record, RecordHandoffReason.ASSIGNMENT_ENDED)
                    }
                    continue
                }

                val pendingRecords = countPendingCommitRecords()
                if (pendingRecords < pendingRecordsAtLastAttempt) {
                    pendingRecordsAtLastAttempt = pendingRecords
                }
                val now = System.currentTimeMillis()
                val intervalReached = now - lastCommitAt >= commitIntervalMs
                val recordsThresholdReached =
                    pendingRecords - pendingRecordsAtLastAttempt >= commitRecordsThreshold.toLong()
                if (intervalReached || recordsThresholdReached) {
                    val result = commitOffsets(consumer, assignedPartitions)
                    lastCommitAt = now
                    pendingRecordsAtLastAttempt = when (result) {
                        CommitAttemptResult.FAILED -> pendingRecords
                        CommitAttemptResult.NO_OFFSETS,
                        CommitAttemptResult.SUCCEEDED -> 0L
                    }
                }

                val records = pollRecords(consumer, state)
                val iterator = records.iterator()
                if (state == State.ACTIVE) {
                    while (iterator.hasNext()) {
                        val record = iterator.next()
                        if (!observeRecordOffset(record)) {
                            stash.addBounded(record, stashCapacity)
                            unobservedRecords += record
                            continue
                        }
                        if (!recordSink.tryEmit(record)) {
                            state = State.PAUSED
                            stash.addBounded(record, stashCapacity)
                            pause(consumer)
                            break
                        }
                    }
                }

                while (iterator.hasNext()) {
                    val record = iterator.next()
                    stash.addBounded(record, stashCapacity)
                    unobservedRecords += record
                }

                val queueAvailable = drainStash(
                    consumer,
                    stash,
                    unobservedRecords,
                    trackerBlockedRecords,
                    trackerPausedPartitions
                )
                if (!queueAvailable && state == State.ACTIVE) {
                    state = State.PAUSED
                    pause(consumer)
                }
                if (state == State.PAUSED && queueAvailable && stash.size <= maxPollRecords) {
                    state = State.ACTIVE
                    resume(consumer)
                }
            }
        } finally {
            while (stash.isNotEmpty()) {
                discardPolledRecord(stash.removeFirst(), RecordHandoffReason.CONSUMER_FAILED)
            }
            activeStash = null
            activeUnobservedRecords = null
            activeTrackerBlockedRecords = null
            activeTrackerPausedPartitions = null
        }
    }

    /**
     * Poll loop states for tracked at-least-once processing.
     *
     * - ACTIVE: normal poll and dispatch.
     * - PAUSED: downstream saturated; Kafka paused; draining stash.
     * - DRAINING_TAIL: shutdown requested; Kafka paused; draining stash; no new intake.
     * - TAIL_DRAINED: tail drained and ready signal emitted.
     */
    private enum class State(
        val pollTimeout: Duration,
        val shuttingDown: Boolean
    ) {
        ACTIVE(Duration.ofMillis(250L), false),
        PAUSED(Duration.ZERO, false),
        DRAINING_TAIL(Duration.ZERO, true),
        TAIL_DRAINED(Duration.ZERO, true)
    }

    private enum class CommitAttemptResult {
        NO_OFFSETS,
        SUCCEEDED,
        FAILED
    }

    private class PartitionHandoffTimeoutException(message: String) : RuntimeException(message)

    private class PartitionHandoffCommitException(message: String) : RuntimeException(message)

    private class LostAssignmentException : RuntimeException()

    private class RecoveryTimeoutException(message: String) : RuntimeException(message)

    private fun Throwable.isFatalKafkaError(): Boolean =
        this is AuthenticationException || this is AuthorizationException || this is InvalidConfigurationException

    private inline fun <reified T : Throwable> Throwable.hasCause(): Boolean {
        var current: Throwable? = this
        while (current != null) {
            if (current is T) return true
            current = current.cause
        }
        return false
    }

    private companion object {
        const val PARTITION_HANDOFF_TIMEOUT_NANOS = 30_000_000_000L
        const val RECOVERY_RETRY_BACKOFF_MILLIS = 1_000L
        const val RECOVERY_TIMEOUT_NANOS = 120_000_000_000L
    }
}
