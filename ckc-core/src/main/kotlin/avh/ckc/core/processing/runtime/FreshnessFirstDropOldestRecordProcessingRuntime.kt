package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordProcessingContext
import avh.ckc.core.RetryPolicy
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.processing.AdmittedRecordInterceptor
import avh.ckc.core.processing.ProcessedRecordTracker
import avh.ckc.core.processing.localRecordInterceptor
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CancellableContinuation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.suspendCancellableCoroutine
import org.apache.kafka.clients.consumer.ConsumerRecord
import kotlin.coroutines.resume
import kotlin.time.Duration

internal class FreshnessFirstDropOldestRecordProcessingRuntime<K, V>(
    workerConcurrency: Int,
    private val workChannelCapacity: Int,
    freshnessMaxRecordAge: Duration?,
    processingDispatcher: CoroutineDispatcher,
    scope: CoroutineScope,
    metrics: ConsumerMetrics<K, V>,
    handler: KafkaRecordHandler<K, V>,
    retryPolicy: RetryPolicy,
    processingFailureHandler: ProcessingFailureHandler<K, V>,
    recordProcessingContext: RecordProcessingContext<K, V>?,
    processedRecordTracker: ProcessedRecordTracker,
    interceptor: AdmittedRecordInterceptor<K, V> = localRecordInterceptor()
) : BaseUnorderedRecordProcessingRuntime<K, V>(
    workerConcurrency = workerConcurrency,
    workChannelCapacity = workChannelCapacity,
    processingDispatcher = processingDispatcher,
    scope = scope,
    metrics = metrics,
    handler = handler,
    retryPolicy = retryPolicy,
    processingFailureHandler = processingFailureHandler,
    recordProcessingContext = recordProcessingContext,
    processedRecordTracker = processedRecordTracker,
    interceptor = interceptor,
    recordDropPolicy = FreshnessRecordAgeDropPolicy(freshnessMaxRecordAge, metrics)
) {
    private val queue = ArrayDeque<ConsumerRecord<K, V>>()
    private val waitingWorkers = ArrayDeque<CancellableContinuation<ConsumerRecord<K, V>?>>()
    private var closed = false

    override fun enqueueWork(record: ConsumerRecord<K, V>): Boolean {
        var waiter: CancellableContinuation<ConsumerRecord<K, V>?>? = null
        var evicted: ConsumerRecord<K, V>? = null
        var evictionReason: RecordDropReason? = null
        val assigned = synchronized(queue) {
            if (closed) return false
            processedRecordTracker.admitToQueue(record) {
                waiter = waitingWorkers.removeFirstOrNull()
                if (waiter == null) {
                    if (queue.size == workChannelCapacity) {
                        val oldest = queue.first()
                        evictionReason = RecordDropReason.QUEUE_OVERFLOW.takeIf {
                            processedRecordTracker.hasCurrentAssignment(oldest)
                        }
                        evicted = queue.removeFirst()
                    }
                    queue.addLast(record)
                }
            }
        }
        if (!assigned) {
            discardQueuedWork(record)
            return true
        }
        waiter?.deliver(record)
        evicted?.let { discardQueuedWork(it, evictionReason) }
        return true
    }

    override suspend fun receiveWork(): ConsumerRecord<K, V>? {
        currentCoroutineContext().ensureActive()
        synchronized(queue) {
            queue.removeFirstOrNull()?.let { return it }
            if (closed) return null
        }

        return suspendCancellableCoroutine { worker ->
            worker.invokeOnCancellation { synchronized(queue) { waitingWorkers.remove(worker) } }
            val record = synchronized(queue) {
                if (!worker.isActive) return@suspendCancellableCoroutine
                queue.removeFirstOrNull().also {
                    if (it == null && !closed) {
                        waitingWorkers.addLast(worker)
                        return@suspendCancellableCoroutine
                    }
                }
            }
            worker.deliver(record)
        }
    }

    private fun CancellableContinuation<ConsumerRecord<K, V>?>.deliver(record: ConsumerRecord<K, V>?) {
        // A worker may be cancelled after it was selected but before its dispatcher resumes it.
        resume(record) { _, abandoned, _ -> abandoned?.let { discardQueuedWork(it) } }
    }

    override fun closeWork(cause: Throwable?) {
        closeQueue(discard = false)
    }

    override fun close(cause: Throwable?) {
        closeQueue(discard = true)
    }

    private fun closeQueue(discard: Boolean) {
        val workers: List<CancellableContinuation<ConsumerRecord<K, V>?>>
        val pending = synchronized(queue) {
            closed = true
            workers = waitingWorkers.toList().also { waitingWorkers.clear() }
            if (discard) queue.toList().also { queue.clear() } else emptyList()
        }
        workers.forEach { it.resume(null) }
        pending.forEach { discardQueuedWork(it) }
    }
}
