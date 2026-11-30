package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordProcessingContext
import avh.ckc.core.RetryPolicy
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.ConsumerRuntimeStatsTracker
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.processing.AdmittedRecordInterceptor
import avh.ckc.core.processing.ProcessedRecordTracker
import avh.ckc.core.processing.localRecordInterceptor
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.BufferOverflow
import kotlinx.coroutines.channels.Channel
import org.apache.kafka.clients.consumer.ConsumerRecord
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration

internal class FreshnessFirstDropOldestRecordProcessingRuntime<K, V>(
    workerConcurrency: Int,
    workChannelCapacity: Int,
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
    private val acceptingRecords = AtomicBoolean(true)

    override fun createChannel(
        capacity: Int,
        runtimeStats: ConsumerRuntimeStatsTracker
    ): Channel<ConsumerRecord<K, V>> =
        Channel(
            capacity = capacity,
            onBufferOverflow = BufferOverflow.DROP_OLDEST,
            onUndeliveredElement = { record ->
                runtimeStats.onWorkDequeued()
                if (acceptingRecords.get() && processedRecordTracker.hasCurrentAssignment(record)) {
                    metrics.onRecordDropped(record, RecordDropReason.QUEUE_OVERFLOW)
                } else {
                    reportAssignmentEnd(record)
                }
                processedRecordTracker.discard(record)
            }
        )

    override fun close(cause: Throwable?) {
        acceptingRecords.set(false)
        super.close(cause)
        cancelQueuedWork()
    }

    override suspend fun stop() {
        acceptingRecords.set(false)
        super.stop()
    }
}
