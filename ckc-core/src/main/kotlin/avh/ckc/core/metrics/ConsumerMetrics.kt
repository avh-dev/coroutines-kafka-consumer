package avh.ckc.core.metrics

import org.apache.kafka.clients.consumer.Consumer
import org.apache.kafka.clients.consumer.ConsumerRecord

/**
 * Metrics callback surface for observing a [avh.ckc.core.CoroutinesKafkaConsumer].
 *
 * Implementations are expected to be non-blocking and safe to call from multiple coroutine contexts:
 * poll loops, worker coroutines, and shutdown paths can invoke callbacks concurrently. All methods have no-op
 * defaults so consumers can implement only the signals they export. Keep callbacks exception-free.
 * Callback exceptions can propagate into the core runtime.
 */
interface ConsumerMetrics<K, V> {
    /** Returns the requested backend binding when supported, or `null`. Wrappers can delegate this lookup. */
    fun <T : Any> unwrap(type: Class<T>): T? = null

    /**
     * Returns the metrics binding owned by one auxiliary consumer runtime.
     *
     * Stateless callback implementations may return themselves. Adapters that bind gauges or native Kafka
     * clients must return an independently unbindable binding for every distinct [bindingId].
     */
    fun runtimeBinding(bindingId: String): ConsumerMetrics<K, V> = this

    /**
     * Binds metrics exposed by the underlying Kafka consumer used by one poll loop.
     *
     * [pollLoopId] is stable within the owning [avh.ckc.core.CoroutinesKafkaConsumer]. Implementations may use it
     * to distinguish multiple Kafka clients created for concurrent poll loops. The callback runs on the poll-loop
     * thread immediately after the client is created and before it subscribes.
     */
    fun bindKafkaClientMetrics(pollLoopId: Int, consumer: Consumer<K, V>) = Unit

    /**
     * Unbinds Kafka client metrics previously registered for [pollLoopId].
     *
     * Called from the poll-loop shutdown path before the underlying Kafka consumer is closed.
     */
    fun unbindKafkaClientMetrics(pollLoopId: Int) = Unit

    /**
     * Binds runtime-level gauges for a consumer instance.
     *
     * The supplied [stats] object is a live read-only view. Gauge implementations should keep a reference to it
     * and sample values when their metrics backend scrapes or publishes measurements.
     */
    fun bindRuntimeMetrics(stats: ConsumerRuntimeStats) = Unit

    /**
     * Unbinds runtime-level gauges previously registered for this consumer instance.
     *
     * Called during consumer shutdown so metrics backends can remove gauges that hold runtime object references.
     */
    fun unbindRuntimeMetrics() = Unit

    /**
     * Binds partition-level gauges after a partition is assigned to the consumer.
     *
     * The supplied [stats] object is a live read-only view for the assigned partition.
     * [pollLoopId] identifies its current owner so a later stale unbind can be ignored.
     */
    fun bindPartitionMetrics(pollLoopId: Int, stats: ConsumerPartitionStats) = Unit

    /**
     * Unbinds partition-level gauges when a partition is revoked from [pollLoopId].
     *
     * Implementations must ignore a stale unbind after the same partition has moved to another poll loop.
     */
    fun unbindPartitionMetrics(pollLoopId: Int, stats: ConsumerPartitionStats) = Unit

    /**
     * Records a Kafka poll attempt.
     *
     * [durationNanos] measures the poll call duration. [recordsCount] is the number of records returned by Kafka.
     */
    fun onPoll(recordsCount: Int, durationNanos: Long) = Unit

    /**
     * Records a successfully processed record after user handler execution completes.
     *
     * [endToEndLatencyMillis] is measured from the Kafka record timestamp through successful terminal
     * processing. [durationNanos] covers configured handler retries and successful handler execution.
     */
    fun onRecordProcessed(
        key: K?,
        value: V?,
        record: ConsumerRecord<K, V>,
        endToEndLatencyMillis: Long,
        durationNanos: Long
    ) = Unit

    /**
     * Records a successful source outcome and identifies whether this consumer ran the handler.
     * The compatibility overload remains the audit seam for implementations that need both local
     * and remotely confirmed success. When [processedRemotely] is true, durations describe the
     * source-side lifecycle including delegation, in milliseconds for end-to-end latency and
     * nanoseconds for processing. Adapters can use the flag to avoid counting recipient handler
     * execution again in ordinary processing series.
     */
    fun onRecordProcessed(
        key: K?,
        value: V?,
        record: ConsumerRecord<K, V>,
        endToEndLatencyMillis: Long,
        durationNanos: Long,
        processedRemotely: Boolean
    ) = onRecordProcessed(key, value, record, endToEndLatencyMillis, durationNanos)

    /**
     * Records a failed record after processing cannot continue.
     *
     * [durationNanos] covers the processing attempt until failure is reported.
     */
    fun onRecordFailed(
        key: K?,
        value: V?,
        record: ConsumerRecord<K, V>,
        error: Throwable,
        durationNanos: Long
    ) = Unit

    /**
     * Records a polled record intentionally discarded by the selected processing mode with a stable reason.
     */
    fun onRecordDropped(record: ConsumerRecord<K, V>, reason: RecordDropReason) = Unit

    /**
     * Records a record released without a terminal outcome that a Kafka owner can replay.
     */
    fun onRecordHandedOff(record: ConsumerRecord<K, V>, reason: RecordHandoffReason) = Unit

    /**
     * Records a retry of the user handler.
     *
     * [attempt] is one-based: the first retry after the initial failed attempt is reported as `1`.
     */
    fun onRetry(
        key: K?,
        value: V?,
        record: ConsumerRecord<K, V>,
        attempt: Int,
        error: Throwable
    ) = Unit

    /**
     * Records a manual commit attempt for backpressure consumers.
     *
     * [partitionsCount] is the number of partitions included in the attempt. [offsetsCount] is the total number of
     * offset positions advanced by the commit. [success] indicates whether Kafka accepted the commit.
     */
    fun onCommit(partitionsCount: Int, offsetsCount: Long, durationNanos: Long, success: Boolean) = Unit

    /**
     * Records the encoded offset-tracker metadata candidate prepared for one partition in a Kafka commit.
     *
     * This callback runs before each commit attempt, including retries. [stats] indicates whether the candidate
     * fits CKC's local metadata size limit and is attached to the attempt; it does not indicate Kafka acceptance.
     */
    fun onOffsetCommitMetadataEncoded(stats: OffsetCommitMetadataStats) = Unit

    /**
     * Records a Kafka consumer pause or resume event caused by downstream backpressure.
     *
     * [partitionsCount] is the number of assigned partitions passed to KafkaConsumer.pause/resume.
     */
    fun onBackpressurePauseResume(action: BackpressureAction, partitionsCount: Int) = Unit

    /** Records a normal partition handoff, including timeout and failed final commit outcomes. */
    fun onPartitionHandoff(durationNanos: Long, outcome: LifecycleOutcome) = Unit

    /** Records the complete user-requested shutdown drain and finalization sequence. */
    fun onShutdown(durationNanos: Long, outcome: LifecycleOutcome) = Unit

    /** Records one Kafka client recovery attempt after an assignment was lost. */
    fun onRecoveryAttempt() = Unit

    /** Records the duration and outcome of one recovery cycle. */
    fun onRecoveryCompleted(durationNanos: Long, outcome: LifecycleOutcome) = Unit

    /** Updates recovery activity for a poll loop; adapters aggregate loops per consumer. */
    fun onRecoveryStateChanged(active: Boolean) = Unit

    /**
     * Records an unrecoverable consumer-level failure.
     */
    fun onConsumerFailure(error: Throwable) = Unit

    companion object {
        /** No-op metrics implementation used when metrics are not configured. */
        val NOOP: ConsumerMetrics<Any?, Any?> = object : ConsumerMetrics<Any?, Any?> {}
    }
}

enum class BackpressureAction {
    PAUSE,
    RESUME
}

enum class LifecycleOutcome {
    SUCCESS,
    FAILURE,
    TIMEOUT
}

enum class RecordDropReason {
    ALREADY_PROCESSED,
    QUEUE_OVERFLOW,
    REPLACED_BY_NEWER_KEY_RECORD,
    NEW_KEY_QUEUE_FULL,
    STALE_AGE,
    /** A lossy runtime intentionally discarded the record while its local lifecycle ended. */
    LIFECYCLE_DISCARD
}

enum class RecordHandoffReason {
    /** The local assignment generation ended before the record reached a terminal outcome. */
    ASSIGNMENT_ENDED,
    /** The consumer failed before reaching a terminal outcome; Kafka may replay the record. */
    CONSUMER_FAILED
}

internal fun <K, V> ConsumerMetrics<K, V>.onFreshnessAssignmentEnd(
    record: ConsumerRecord<K, V>,
    handoffReason: RecordHandoffReason?
) {
    if (handoffReason == null) {
        onRecordDropped(record, RecordDropReason.LIFECYCLE_DISCARD)
    } else {
        onRecordHandedOff(record, handoffReason)
    }
}
