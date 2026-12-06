package avh.ckc.core.polling.partition

import avh.ckc.core.VisibleForTesting
import avh.ckc.core.extension.ConsumerBackpressureObserver
import avh.ckc.core.metrics.RecordHandoffReason
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import java.util.IdentityHashMap
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Job
import kotlin.arrayOfNulls
import kotlin.math.max
import kotlin.time.Duration

/**
 * Lock-free registry for mapping Kafka (topic, partition) to a [PartitionState].
 *
 * ## Purpose
 * The registry is optimized for the common Kafka consumer workload:
 *  - extremely frequent lookups per record (hot path)
 *  - very rare structural updates (partition rebalance callbacks)
 *
 * It stores per-topic partition states in arrays for O(1) access by partition index:
 *
 * `topic -> Array<PartitionState?>`
 *
 * ## Concurrency model
 * - Lookups are **lock-free** and read from a single volatile snapshot.
 * - Updates (assignment / revocation) are performed under a monitor lock and published by
 *   **replacing the whole snapshot**.
 * - Arrays in the published snapshot are treated as immutable: updates use copy-on-write
 *   to avoid mutating data observed by readers.
 *
 * This provides wait-free reads with predictable latency, which is important for high-throughput
 * pipelines.
 *
 * ## Notes
 * - The registry does not require knowledge of topic partition counts ahead of time.
 *   Capacity is derived from assignments and grown as needed.
 * - If a topic has a very sparse or extremely large partition id range, an array-based layout
 *   may allocate extra space; this is typically acceptable for Kafka partitioning patterns.
 */
internal class PartitionRegistry(
    private val maxTrackedOffsetsPerPartition: Int = 1_048_576,
    private val tracksProcessedOffsets: Boolean = true
) {
    private val firstAssignmentResult = CompletableDeferred<Long>()
    val firstAssignment: Deferred<Long> get() = firstAssignmentResult
    @Volatile
    var backpressureObserver: ConsumerBackpressureObserver? = null
    private var recordedFirstAssignment = false
    private val recordLeases = IdentityHashMap<ConsumerRecord<*, *>, PartitionLease>()
    private val activeJobs = IdentityHashMap<ConsumerRecord<*, *>, Job>()
    private val cancellationRequested = IdentityHashMap<ConsumerRecord<*, *>, Boolean>()

    @Volatile
    private var terminal = false

    /**
     * Volatile snapshot: topic -> partition state array.
     *
     * Readers access this snapshot without synchronization.
     * Writers replace the reference under synchronization (copy-on-write).
     */
    @Volatile
    private var topicPartitionStateMap: Map<String, Array<PartitionState?>> = emptyMap()

    /**
     * Applies a new partition assignment.
     *
     * This method is called from the consumer rebalance callback (onPartitionsAssigned)
     *
     * Behavior:
     * - Ensures per-topic arrays are present and have enough capacity.
     * - Creates a new [PartitionState] for each assignment. The previous owner retains its state for cleanup.
     * - Publishes a new snapshot atomically.
     *
     * Thread-safety:
     * - Synchronized to serialize snapshot publication.
     * - Does not block readers.
     *
     * @return partition states for the new assignments.
     */
    fun onPartitionsAssigned(partitions: Collection<TopicPartition>): List<PartitionState> {
        if (partitions.isEmpty()) return emptyList()

        val assignedPartitionStates = mutableListOf<PartitionState>()
        val maxPartitionsByTopic = calcMaxPartitionByTopic(partitions)

        val firstAssignmentTime = synchronized(this) {
            val newTopicPartitionStateMap = copyAndEnsureCapacity(maxPartitionsByTopic)

            for (tp in partitions) {
                val partitionStates = newTopicPartitionStateMap[tp.topic()]!!
                val partition = tp.partition()
                val previous = partitionStates[partition]
                previous?.revoke()
                val partitionState = PartitionState(
                    tp, maxTrackedOffsetsPerPartition, tracksProcessedOffsets,
                    generation = (previous?.lease?.generation ?: 0L) + 1L
                )
                partitionStates[partition] = partitionState
                assignedPartitionStates += partitionState
            }
            topicPartitionStateMap = newTopicPartitionStateMap
            if (recordedFirstAssignment) null else {
                recordedFirstAssignment = true
                backpressureObserver?.onFirstAssignment()
                System.currentTimeMillis()
            }
        }
        firstAssignmentTime?.let(firstAssignmentResult::complete)
        return assignedPartitionStates
    }

    /**
     * Hot-path lookup by [ConsumerRecord].
     *
     * Lock-free: reads a single volatile snapshot and performs O(1) access.
     */
    fun partitionStateFor(record: ConsumerRecord<*, *>): PartitionState? =
        partitionStateFor(record.topic(), record.partition());

    /**
     * Hot-path lookup by [TopicPartition].
     *
     * Lock-free: reads a single volatile snapshot and performs O(1) access.
     */
    fun partitionStateFor(topicPartition: TopicPartition): PartitionState? =
        partitionStateFor(topicPartition.topic(), topicPartition.partition());

    /** Snapshot of the currently open ownership generations for one source topic. */
    fun currentLeases(topic: String): Set<PartitionLease> =
        topicPartitionStateMap[topic]
            ?.mapNotNull { it?.currentLease() }
            ?.toSet()
            .orEmpty()

    /** Captures the current assignment generation at poll admission time. */
    fun observe(
        record: ConsumerRecord<*, *>,
        observeOffset: Boolean = true,
        acceptOffset: Boolean = false,
        state: PartitionState? = partitionStateFor(record)
    ): PartitionLease? {
        if (terminal) return null
        val lease = state?.currentLease() ?: return null
        if (observeOffset && !state.observe(record.offset())) return null
        if (acceptOffset) state.accept(record.offset())
        synchronized(recordLeases) { recordLeases[record] = lease }
        return lease
    }

    fun tryStart(record: ConsumerRecord<*, *>): Boolean {
        if (terminal) return false
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return false
        if (terminal) return false
        return lease.state.tryStart()
    }

    fun hasCurrentAssignment(record: ConsumerRecord<*, *>): Boolean {
        if (terminal) return false
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return false
        return lease.state.currentLease() != null
    }

    fun admitToQueue(record: ConsumerRecord<*, *>, enqueue: () -> Unit): Boolean {
        if (terminal) return false
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return false
        return lease.state.mutateQueueWhileAssigned(enqueue)
    }

    fun finish(record: ConsumerRecord<*, *>) {
        val lease = synchronized(recordLeases) {
            activeJobs.remove(record)
            cancellationRequested.remove(record)
            recordLeases.remove(record)
        } ?: return
        lease.state.finish()
    }

    fun isProcessed(record: ConsumerRecord<*, *>): Boolean {
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return false
        return lease.state.isProcessed(record.offset())
    }

    fun markProcessed(record: ConsumerRecord<*, *>) {
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return
        lease.state.markProcessed(record.offset())
    }

    fun discard(record: ConsumerRecord<*, *>) {
        synchronized(recordLeases) {
            activeJobs.remove(record)
            cancellationRequested.remove(record)
            recordLeases.remove(record)
        }
    }

    fun reportFreshnessAssignmentEnd(
        record: ConsumerRecord<*, *>,
        fallbackReason: RecordHandoffReason = if (terminal) {
            RecordHandoffReason.CONSUMER_FAILED
        } else {
            RecordHandoffReason.ASSIGNMENT_ENDED
        },
        report: (RecordHandoffReason?) -> Unit
    ) {
        val lease = synchronized(recordLeases) { recordLeases[record] }
        if (lease != null) {
            lease.reportAbandoned(record.offset(), report)
        } else {
            report(fallbackReason)
        }
    }

    fun attach(record: ConsumerRecord<*, *>, job: Job) {
        synchronized(recordLeases) {
            if (!recordLeases.containsKey(record) || cancellationRequested.containsKey(record)) {
                job.cancel()
            } else {
                activeJobs[record] = job
            }
        }
    }

    fun isCancellationRequested(record: ConsumerRecord<*, *>): Boolean =
        synchronized(recordLeases) { cancellationRequested.containsKey(record) }

    fun isTerminallyClosed(): Boolean = terminal

    suspend fun awaitRetryPermission(record: ConsumerRecord<*, *>, retryDelay: Duration): Boolean {
        val lease = synchronized(recordLeases) { recordLeases[record] } ?: return false
        return lease.state.awaitRetryPermission(retryDelay)
    }

    fun cancelActive(leases: Set<PartitionLease>) {
        val jobs = synchronized(recordLeases) {
            recordLeases.entries
                .filter { (_, lease) -> lease in leases }
                .mapNotNull { (record, _) ->
                    cancellationRequested[record] = true
                    activeJobs[record]
                }
        }
        jobs.forEach { it.cancel() }
    }

    fun cancelAllActive() {
        // This is the terminal gate: it is closed before inspecting jobs, so neither a
        // queued record nor a worker racing between tryStart/attach can start user code.
        terminal = true
        val jobs = synchronized(recordLeases) {
            recordLeases.keys.forEach { cancellationRequested[it] = true }
            activeJobs.values.toList()
        }
        topicPartitionStateMap.values.forEach { states -> states.filterNotNull().forEach { it.revoke() } }
        jobs.forEach { it.cancel() }
    }

    /**
     * Builds a new snapshot based on the current one and ensures capacity for the given topics.
     *
     * Copy-on-write rules:
     * - If a topic is new -> allocate a new array.
     * - If a topic exists -> copy the existing array (and resize if needed).
     *
     * This guarantees that arrays visible to readers are never mutated.
     */
    private fun copyAndEnsureCapacity(
        maxPartitionByTopic: Map<String, Int>
    ) : Map<String, Array<PartitionState?>> {
        val newTopicPartitionStatesMap = topicPartitionStateMap.toMutableMap()
        for (e in maxPartitionByTopic) {
            val topic = e.key
            val reqSize = e.value + 1
            val partitionStates= newTopicPartitionStatesMap[topic]
            newTopicPartitionStatesMap[topic] = when {
                partitionStates == null -> arrayOfNulls<PartitionState?>(reqSize)
                else -> partitionStates.copyOf(max(reqSize, partitionStates.size))
            }
        }
        return newTopicPartitionStatesMap
    }

    /**
     * Computes maximum partition index per topic for the given assignment.
     *
     * Used to pre-size per-topic arrays before inserting partition states.
     */
    private fun calcMaxPartitionByTopic(partitions: Collection<TopicPartition>): Map<String, Int> {
        val map = mutableMapOf<String, Int>()
        for (tp in partitions) {
            val topic = tp.topic()
            val partition = tp.partition()
            val currentMaxPartition = map[topic]
            if (currentMaxPartition == null || currentMaxPartition < partition) {
                map[topic] = partition
            }
        }
        return map
    }

    /**
     * Internal lock-free lookup.
     *
     * @return the [PartitionState] for the given (topic, partition) or null if missing/out of range.
     */
    private fun partitionStateFor(topic: String, partition: Int): PartitionState? {
        val states = topicPartitionStateMap[topic] ?: return null
        if (states.size <= partition) {
            return null
        }
        return states[partition]
    }

    @VisibleForTesting
    internal fun snapshotForTest() = topicPartitionStateMap
}
