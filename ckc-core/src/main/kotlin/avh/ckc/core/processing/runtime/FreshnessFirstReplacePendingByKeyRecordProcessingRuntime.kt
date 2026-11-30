package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordProcessingContext
import avh.ckc.core.RetryPolicy
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.ConsumerRuntimeStatsTracker
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.metrics.onFreshnessAssignmentEnd
import avh.ckc.core.processing.AdmittedRecordInterceptor
import avh.ckc.core.processing.ProcessedRecordTracker
import avh.ckc.core.processing.RecordProcessingRuntime
import avh.ckc.core.processing.RecordProcessor
import avh.ckc.core.processing.localRecordInterceptor
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import org.apache.kafka.clients.consumer.ConsumerRecord
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.Duration

/**
 * Freshness-first runtime that coalesces queued records by deserialized Kafka key.
 *
 * The channel contains envelopes, not raw records. A key may have at most one queued envelope in [states]:
 * newer records for the same queued key replace the envelope payload, while records for new keys are admitted
 * only while [admissionBudget] has room. In-flight records are never replaced under a worker; if a newer same-key
 * record arrives while the previous one is being processed, it becomes the single queued successor.
 *
 * Processing-completion tracking is intentionally disabled for this runtime. The poll loop explicitly commits
 * its latest accepted position, so replaced and dropped records remain part of freshness-first progress.
 */
internal class FreshnessFirstReplacePendingByKeyRecordProcessingRuntime<K, V>(
    private val workerConcurrency: Int,
    workChannelCapacity: Int,
    freshnessMaxRecordAge: Duration?,
    private val processingDispatcher: CoroutineDispatcher,
    private val scope: CoroutineScope,
    private val metrics: ConsumerMetrics<K, V>,
    handler: KafkaRecordHandler<K, V>,
    retryPolicy: RetryPolicy,
    processingFailureHandler: ProcessingFailureHandler<K, V>,
    recordProcessingContext: RecordProcessingContext<K, V>?,
    private val processedRecordTracker: ProcessedRecordTracker,
    interceptor: AdmittedRecordInterceptor<K, V> = localRecordInterceptor(),
    workChannelFactory: (Int, (Envelope<K, V>) -> Unit) -> Channel<Envelope<K, V>> = { capacity, onUndelivered ->
        Channel(capacity, onUndeliveredElement = onUndelivered)
    }
) : RecordProcessingRuntime<K, V> {
    private val recordProcessor = RecordProcessor(
        handler = handler,
        retryPolicy = retryPolicy,
        metrics = metrics,
        processingFailureHandler = processingFailureHandler,
        onRecordProcessed = processedRecordTracker::markProcessed,
        interceptor = interceptor,
        awaitRetryPermission = processedRecordTracker::awaitRetryPermission,
        recordProcessingContext = recordProcessingContext
    )
    private val recordDropPolicy = FreshnessRecordAgeDropPolicy(freshnessMaxRecordAge, metrics)
    private val runtimeStats = ConsumerRuntimeStatsTracker(
        workerCount = workerConcurrency,
        workQueueCapacity = workChannelCapacity
    )
    private val admissionBudget = AdmissionBudget(workChannelCapacity, runtimeStats)
    private val states = ConcurrentHashMap<RecordKeyIdentity, KeyState<K, V>>()
    private val acceptingRecords = AtomicBoolean(true)
    // Set only for terminal/lifecycle cancellation. Graceful draining keeps failure reporting enabled.
    private val lifecycleCancellationRequested = AtomicBoolean(false)
    private val workChannel by lazy {
        workChannelFactory(workChannelCapacity) { releaseQueuedEnvelope(it) }
    }

    private var workerJobs: List<Job> = emptyList()

    override fun start(onFailure: (Throwable) -> Unit) {
        workerJobs = List(workerConcurrency) { workerIndex ->
            scope.launch(processingDispatcher + CoroutineName("KafkaFreshnessByKeyWorker-$workerIndex")) {
                runWorker()
            }.also { job ->
                job.invokeOnCompletion { cause ->
                    if (cause != null && !lifecycleCancellationRequested.get()) {
                        close(cause)
                        onFailure(cause)
                    }
                }
            }
        }

        metrics.bindRuntimeMetrics(runtimeStats)
    }

    override fun tryEmit(record: ConsumerRecord<K, V>): Boolean {
        if (processedRecordTracker.isProcessed(record)) {
            metrics.onRecordDropped(record, RecordDropReason.ALREADY_PROCESSED)
            processedRecordTracker.discard(record)
            return true
        }
        val key = keyFor(record)
        var envelopeToSend: Envelope<K, V>? = null
        var replacedRecord: ConsumerRecord<K, V>? = null
        var replacedWhileAssigned = false
        var dropIncoming = false
        var assigned = false
        var accepting = false

        // All per-key transitions happen under ConcurrentHashMap.compute() so admission, replacement,
        // and worker claim/finish cannot remove or overwrite each other's state out of order.
        states.compute(key) { _, current ->
            if (!acceptingRecords.get()) return@compute current
            accepting = true
            var next = current
            assigned = processedRecordTracker.admitToQueue(record) {
                val state = current ?: KeyState()
                val queued = state.queued
                when {
                    queued != null -> {
                        replacedWhileAssigned = processedRecordTracker.hasCurrentAssignment(queued.record)
                        replacedRecord = queued.record
                        queued.record = record
                        next = state
                    }
                    admissionBudget.tryAcquire() -> {
                        val envelope = Envelope(key, record)
                        state.queued = envelope
                        if (!state.inFlight) envelopeToSend = envelope
                        next = state
                    }
                    else -> dropIncoming = true
                }
            }
            next
        }

        if (!accepting) return false
        if (!assigned) {
            abandonQueuedRecord(record)
            return true
        }
        replacedRecord?.let {
            if (replacedWhileAssigned) {
                metrics.onRecordDropped(it, RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD)
                processedRecordTracker.discard(it)
            } else {
                abandonQueuedRecord(it)
            }
        }
        if (dropIncoming) {
            metrics.onRecordDropped(record, RecordDropReason.NEW_KEY_QUEUE_FULL)
            processedRecordTracker.discard(record)
            return true
        }

        val envelope = envelopeToSend ?: return true
        if (workChannel.trySend(envelope).isSuccess) return true
        // Return this record to the stash only if nobody replaced or removed it.
        return !releaseQueuedEnvelope(envelope, retryRecord = record)
    }

    override fun close(cause: Throwable?) {
        lifecycleCancellationRequested.set(true)
        acceptingRecords.set(false)
        workChannel.close(cause)
        releaseAllQueuedEnvelopes()
    }

    override fun stateSnapshot() = runtimeStats.snapshot()

    override suspend fun stop() {
        acceptingRecords.set(false)
        try {
            // Do not close the hand-off channel while an in-flight key still owns a queued
            // successor: finish() must be able to schedule that successor before workers exit.
            while (states.values.any { it.inFlight || it.queued != null }) {
                delay(1)
            }
            workChannel.close()
            workerJobs.joinAll()
        } finally {
            releaseAllQueuedEnvelopes()
            metrics.unbindRuntimeMetrics()
        }
    }

    private suspend fun runWorker() {
        while (currentCoroutineContext().isActive) {
            val envelope = workChannel.receiveCatching().getOrNull() ?: break
            val record = claim(envelope) ?: continue
            if (!processedRecordTracker.tryStart(record)) {
                abandonQueuedRecord(record)
                finish(envelope.key)
                continue
            }
            runtimeStats.onWorkerStarted()
            try {
                if (!recordDropPolicy.shouldDrop(record)) {
                    recordProcessor.processWithLease(
                        record, processedRecordTracker, reportWorkerCancellation = true, ::reportAssignmentEnd
                    )
                }
            } finally {
                runtimeStats.onWorkerFinished()
                processedRecordTracker.finish(record)
                finish(envelope.key)
            }
        }
    }

    private fun claim(envelope: Envelope<K, V>): ConsumerRecord<K, V>? {
        var record: ConsumerRecord<K, V>? = null
        states.compute(envelope.key) { _, state ->
            if (state == null || state.queued !== envelope) {
                state
            } else {
                // Capture the record snapshot before processing so later arrivals for the same key create
                // or replace a queued successor instead of mutating the record being handled.
                state.queued = null
                state.inFlight = true
                record = envelope.record
                admissionBudget.release()
                state
            }
        }
        return record
    }

    private fun finish(key: RecordKeyIdentity) {
        var successor: Envelope<K, V>? = null
        states.compute(key) { _, state ->
            if (state == null) {
                null
            } else {
                state.inFlight = false
                successor = state.queued
                if (successor == null) null else state
            }
        }
        successor?.let { envelope ->
            if (!workChannel.trySend(envelope).isSuccess) releaseQueuedEnvelope(envelope)
        }
    }

    /** Returns true when the caller still owns [retryRecord] and can return it to the poll stash. */
    private fun releaseQueuedEnvelope(
        envelope: Envelope<K, V>,
        retryRecord: ConsumerRecord<K, V>? = null
    ): Boolean {
        var removed: ConsumerRecord<K, V>? = null
        states.computeIfPresent(envelope.key) { _, state ->
            if (state.queued !== envelope) {
                state
            } else {
                removed = envelope.record
                state.queued = null
                if (state.inFlight) state else null
            }
        }
        val record = removed ?: return false
        admissionBudget.release()
        if (record === retryRecord) return true
        abandonQueuedRecord(record)
        return false
    }

    private fun releaseAllQueuedEnvelopes() {
        states.forEach { (key, _) ->
            var record: ConsumerRecord<K, V>? = null
            states.computeIfPresent(key) { _, state ->
                record = state.queued?.record
                state.queued = null
                if (state.inFlight) state else null
            }
            record?.let {
                admissionBudget.release()
                abandonQueuedRecord(it)
            }
        }
    }

    private fun abandonQueuedRecord(record: ConsumerRecord<K, V>) {
        reportAssignmentEnd(record)
        processedRecordTracker.discard(record)
    }

    private fun reportAssignmentEnd(record: ConsumerRecord<K, V>) {
        processedRecordTracker.reportFreshnessAssignmentEnd(record) { reason ->
            metrics.onFreshnessAssignmentEnd(record, reason)
        }
    }

    private fun keyFor(record: ConsumerRecord<K, V>): RecordKeyIdentity =
        RecordKeyIdentity.from(record.key())

    private class KeyState<K, V>(
        var queued: Envelope<K, V>? = null,
        var inFlight: Boolean = false
    )

    internal class Envelope<K, V>(
        val key: RecordKeyIdentity,
        var record: ConsumerRecord<K, V>
    )

    private class AdmissionBudget(
        private val capacity: Int,
        private val runtimeStats: ConsumerRuntimeStatsTracker
    ) {
        private val used = AtomicInteger(0)

        fun tryAcquire(): Boolean {
            while (true) {
                val current = used.get()
                if (current >= capacity) {
                    return false
                }
                if (used.compareAndSet(current, current + 1)) {
                    runtimeStats.onWorkEnqueued()
                    return true
                }
            }
        }

        fun release() {
            val released = used.getAndUpdate { current ->
                if (current > 0) current - 1 else 0
            }
            if (released > 0) {
                runtimeStats.onWorkDequeued()
            }
        }
    }
}
