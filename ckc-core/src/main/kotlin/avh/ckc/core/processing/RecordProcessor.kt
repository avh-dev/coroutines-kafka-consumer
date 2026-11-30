package avh.ckc.core.processing

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordProcessingContext
import avh.ckc.core.RetryPolicy
import avh.ckc.core.isFatalJvmError
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.RecordHandoffReason
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.supervisorScope
import org.apache.kafka.clients.consumer.ConsumerRecord
import kotlin.time.Duration
import kotlin.time.Duration.Companion.ZERO

/**
 * Record processing pipeline executed by worker coroutines.
 *
 * Responsibilities:
 * - apply user-configured retry logic to the business handler;
 * - delegate exhausted processing failures to [processingFailureHandler];
 * - notify the owner after successful processing.
 */
internal class RecordProcessor<K, V>(
    private val handler: KafkaRecordHandler<K, V>,
    private val retryPolicy: RetryPolicy,
    private val metrics: ConsumerMetrics<K, V>,
    private val processingFailureHandler: ProcessingFailureHandler<K, V>,
    private val onRecordProcessed: (ConsumerRecord<K, V>) -> Unit,
    private val interceptor: AdmittedRecordInterceptor<K, V> = localRecordInterceptor(),
    private val handoffReason: () -> RecordHandoffReason = { RecordHandoffReason.ASSIGNMENT_ENDED },
    private val awaitRetryPermission: suspend (ConsumerRecord<K, V>, Duration) -> Boolean = { _, delay ->
        if (delay.isPositive()) kotlinx.coroutines.delay(delay)
        true
    },
    private val recordProcessingContext: RecordProcessingContext<K, V>? = null,
    private val currentTimeMillis: () -> Long = System::currentTimeMillis
) {
    /**
     * Processes a single Kafka record end-to-end.
     */
    suspend fun process(
        record: ConsumerRecord<K, V>,
        onOutcome: (RecordProcessingOutcome) -> Unit = {}
    ): RecordProcessingOutcome {
        if (recordProcessingContext == null) return processDirect(record).also(onOutcome)

        var outcome: RecordProcessingOutcome? = null
        recordProcessingContext.withRecordContext(record) {
            outcome = processDirect(record).also(onOutcome)
        }
        return checkNotNull(outcome) { "Record processing context did not execute its block" }
    }

    /** Runs a pipeline attached to the lease so partition loss can cancel just this record. */
    suspend fun processWithLease(
        record: ConsumerRecord<K, V>,
        tracker: ProcessedRecordTracker,
        reportWorkerCancellation: Boolean,
        onAssignmentEnd: (ConsumerRecord<K, V>) -> Unit
    ) {
        var hasOutcome = false
        try {
            supervisorScope {
                val pipeline = async(start = CoroutineStart.LAZY) {
                    process(record) { outcome ->
                        hasOutcome = true
                        if (outcome is RecordProcessingOutcome.HandedOff) onAssignmentEnd(record)
                    }
                }
                tracker.attach(record, pipeline)
                pipeline.start()
                pipeline.await()
            }
        } catch (error: CancellationException) {
            val assignmentCancelled = tracker.isCancellationRequested(record)
            if (!hasOutcome && (assignmentCancelled || reportWorkerCancellation)) onAssignmentEnd(record)
            if (!assignmentCancelled) throw error
        }
    }

    private suspend fun processDirect(record: ConsumerRecord<K, V>): RecordProcessingOutcome {
        val startedAt = System.nanoTime()
        val key = record.key()
        val value = record.value()
        try {
            val outcome = interceptor.process(record) {
                processLocally(record, key, value)
            }
            when (outcome) {
                RecordProcessingOutcome.HandlerSucceeded,
                RecordProcessingOutcome.HandlerSucceededRemotely -> {
                    onRecordProcessed(record)
                    metrics.onRecordProcessed(
                        key = key,
                        value = value,
                        record = record,
                        endToEndLatencyMillis = (currentTimeMillis() - record.timestamp()).coerceAtLeast(0L),
                        durationNanos = System.nanoTime() - startedAt,
                        processedRemotely = outcome == RecordProcessingOutcome.HandlerSucceededRemotely
                    )
                }
                is RecordProcessingOutcome.HandlerFailed -> {
                    onRecordProcessed(record)
                    metrics.onRecordFailed(
                        key = key,
                        value = value,
                        record = record,
                        error = outcome.error,
                        durationNanos = System.nanoTime() - startedAt
                    )
                }
                is RecordProcessingOutcome.PolicyDiscarded ->
                    metrics.onRecordDropped(record, outcome.reason)
                is RecordProcessingOutcome.HandedOff -> Unit
            }
            return outcome
        } catch (error: Throwable) {
            if (error.isCancellation() || error.isFatalJvmError()) {
                throw error
            }
            metrics.onRecordFailed(
                key = null,
                value = null,
                record = record,
                error = error,
                durationNanos = System.nanoTime() - startedAt
            )
            throw error
        }
    }

    private suspend fun processLocally(
        record: ConsumerRecord<K, V>,
        key: K?,
        value: V?
    ): RecordProcessingOutcome {
        // Delegation may have suspended for a remote result after the runtime acquired its lease.
        // Revalidate that lease immediately before the first local handler attempt, not only before retries.
        if (!awaitRetryPermission(record, ZERO)) {
            return RecordProcessingOutcome.HandedOff(handoffReason())
        }
        return try {
            val completed = executeWithRetry(record, key, value) {
                handler.process(record)
            }
            if (completed) {
                RecordProcessingOutcome.HandlerSucceeded
            } else {
                RecordProcessingOutcome.HandedOff(handoffReason())
            }
        } catch (error: Throwable) {
            if (error.isCancellation() || error.isFatalJvmError()) throw error
            processingFailureHandler.handle(record, error)
            RecordProcessingOutcome.HandlerFailed(error)
        }
    }

    /**
     * Executes the user handler with the externally configured retry policy.
     */
    private suspend fun executeWithRetry(
        record: ConsumerRecord<K, V>,
        key: K?,
        value: V?,
        block: suspend () -> Unit
    ): Boolean {
        var retries = 0

        while (true) {
            try {
                block()
                return true
            } catch (error: Throwable) {
                if (error.isCancellation() || error.isFatalJvmError()) {
                    throw error
                }

                val rule = retryPolicy.ruleFor(error) ?: throw error
                if (retries >= rule.maxRetries) {
                    throw error
                }

                // Revoke closes retry admission without treating the record as processed or failed.
                // The next owner will replay it from Kafka's committed offset.
                if (!awaitRetryPermission(record, rule.delay)) return false
                retries++
                metrics.onRetry(key = key, value = value, record = record, attempt = retries, error = error)
            }
        }
    }

    private fun Throwable.isCancellation(): Boolean = this is CancellationException
}
