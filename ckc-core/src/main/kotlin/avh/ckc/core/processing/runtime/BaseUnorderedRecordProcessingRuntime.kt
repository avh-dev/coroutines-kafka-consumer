package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordProcessingContext
import avh.ckc.core.RetryPolicy
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.ConsumerRuntimeStatsTracker
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.metrics.RecordHandoffReason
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
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import org.apache.kafka.clients.consumer.ConsumerRecord

internal abstract class BaseUnorderedRecordProcessingRuntime<K, V>(
    private val workerConcurrency: Int,
    private val workChannelCapacity: Int,
    private val processingDispatcher: CoroutineDispatcher,
    private val scope: CoroutineScope,
    protected val metrics: ConsumerMetrics<K, V>,
    private val handler: KafkaRecordHandler<K, V>,
    private val retryPolicy: RetryPolicy,
    private val processingFailureHandler: ProcessingFailureHandler<K, V>,
    protected val processedRecordTracker: ProcessedRecordTracker,
    private val interceptor: AdmittedRecordInterceptor<K, V> = localRecordInterceptor(),
    private val recordProcessingContext: RecordProcessingContext<K, V>? = null,
    private val recordDropPolicy: FreshnessRecordAgeDropPolicy<K, V>? = null,
    private val handoffOnAssignmentEnd: Boolean = false
) : RecordProcessingRuntime<K, V> {
    private val recordProcessor = RecordProcessor(
        handler = handler,
        retryPolicy = retryPolicy,
        metrics = metrics,
        processingFailureHandler = processingFailureHandler,
        onRecordProcessed = processedRecordTracker::markProcessed,
        interceptor = interceptor,
        handoffReason = ::handoffReason,
        awaitRetryPermission = processedRecordTracker::awaitRetryPermission,
        recordProcessingContext = recordProcessingContext
    )
    private val runtimeStats = ConsumerRuntimeStatsTracker(
        workerCount = workerConcurrency,
        workQueueCapacity = workChannelCapacity
    )
    private val workChannel by lazy {
        Channel<ConsumerRecord<K, V>>(
            capacity = workChannelCapacity,
            onUndeliveredElement = { discardQueuedWork(it) }
        )
    }

    private var workerJobs: List<Job> = emptyList()
    protected open suspend fun receiveWork(): ConsumerRecord<K, V>? = workChannel.receiveCatching().getOrNull()

    protected open fun enqueueWork(record: ConsumerRecord<K, V>): Boolean = workChannel.trySend(record).isSuccess

    protected open fun closeWork(cause: Throwable?) {
        workChannel.close(cause)
    }

    protected fun discardQueuedWork(record: ConsumerRecord<K, V>, dropReason: RecordDropReason? = null) {
        runtimeStats.onWorkDequeued()
        if (dropReason == null) reportAssignmentEnd(record) else metrics.onRecordDropped(record, dropReason)
        processedRecordTracker.discard(record)
    }

    override fun start(onFailure: (Throwable) -> Unit) {
        workerJobs = List(workerConcurrency) { workerIndex ->
            scope.launch(processingDispatcher + CoroutineName("KafkaWorker-$workerIndex")) {
                while (true) {
                    val record = receiveWork() ?: break
                    runtimeStats.onWorkDequeued()
                    if (!processedRecordTracker.tryStart(record)) {
                        reportAssignmentEnd(record)
                        processedRecordTracker.discard(record)
                        continue
                    }
                    runtimeStats.onWorkerStarted()
                    try {
                        if (recordDropPolicy?.shouldDrop(record) != true) {
                            recordProcessor.processWithLease(
                                record, processedRecordTracker, !handoffOnAssignmentEnd, ::reportAssignmentEnd
                            )
                        }
                    } finally {
                        runtimeStats.onWorkerFinished()
                        processedRecordTracker.finish(record)
                    }
                }
            }.also { job ->
                job.invokeOnCompletion { cause ->
                    if (cause != null) {
                        closeWork(cause)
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

        // Account before publication: a worker may receive the element before trySend returns.
        // Failed non-suspending sends never invoke the channel's undelivered-element callback.
        runtimeStats.onWorkEnqueued()
        val accepted = enqueueWork(record)
        if (!accepted) runtimeStats.onWorkDequeued()
        return accepted
    }

    override fun close(cause: Throwable?) {
        closeWork(cause)
    }

    override fun stateSnapshot() = runtimeStats.snapshot()

    override suspend fun stop() {
        try {
            closeWork(null)
            workerJobs.joinAll()
        } finally {
            metrics.unbindRuntimeMetrics()
        }
    }

    protected fun reportAssignmentEnd(record: ConsumerRecord<K, V>) {
        if (handoffOnAssignmentEnd) {
            metrics.onRecordHandedOff(record, handoffReason())
        } else {
            processedRecordTracker.reportFreshnessAssignmentEnd(record) { reason ->
                metrics.onFreshnessAssignmentEnd(record, reason)
            }
        }
    }

    protected fun handoffReason(): RecordHandoffReason =
        if (processedRecordTracker.isTerminallyClosed()) {
            RecordHandoffReason.CONSUMER_FAILED
        } else {
            RecordHandoffReason.ASSIGNMENT_ENDED
        }
}
