package avh.ckc.core

import avh.ckc.core.extension.ConsumerRuntimeFactory
import avh.ckc.core.extension.RecordAdmission
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.processing.AdmittedRecordInterceptor
import avh.ckc.core.processing.localRecordInterceptor
import avh.ckc.core.processing.runtime.isStaleRecord
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import java.time.Duration as JavaDuration
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.function.Consumer
import java.util.function.Function
import java.util.regex.Pattern
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.toKotlinDuration

/**
 * Builder for creating [CoroutinesKafkaConsumer] instances from Java or the Kotlin DSL.
 *
 * Aggregates consumer runtime settings, topic subscription mode, processing semantics,
 * failure handling, and the main record handler into a single user-facing definition.
 */
class CoroutinesKafkaConsumerBuilder<K, V> {
    /**
     * Processing semantics used by the consumer runtime.
     */
    var processingMode: ProcessingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING

    /**
     * Number of worker coroutines processing records from the internal work channel.
     */
    var workerConcurrency: Int = 1

    /**
     * Number of independent Kafka poll loops.
     */
    var consumerPollLoopConcurrency: Int = 1

    /**
     * Interval for periodic best-effort explicit offset commits in every processing mode.
     *
     * The default matches Kafka's `auto.commit.interval.ms` default.
     */
    var commitIntervalMs: Long = 5_000L

    /**
     * Number of records that triggers a commit across all partitions assigned to a poll loop.
     *
     * At-least-once modes count first-time completions, including records beyond the contiguous frontier.
     * Freshness-first modes count accepted records.
     * The time-based [commitIntervalMs] remains a fallback when traffic does not reach this threshold.
     */
    var commitRecordsThreshold: Int = 1_000

    /** Maximum uncompressed offset-tracker ring size for one partition, in bits. */
    var maxTrackedOffsetsPerPartition: Int = 1_048_576

    /**
     * Capacity of the internal work channel between poll loops and workers.
     *
     * In [ProcessingMode.FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY], this limits queued distinct keys rather than total buffered
     * Kafka records. Existing queued keys can still be replaced by newer records without consuming additional
     * capacity.
     */
    var workChannelCapacity: Int = 1024

    /**
     * Maximum Kafka record age accepted by freshness-first modes before user handling.
     *
     * When set, workers drop records older than this duration instead of invoking the handler. This is supported
     * only by freshness-first processing modes because dropping by age would violate at-least-once semantics.
     */
    var freshnessMaxRecordAge: Duration? = null

    /** Maximum time a normal rebalance callback may wait for active partition work. */
    var partitionHandoffTimeout: Duration = 30.seconds
    /** Maximum time stop may drain accepted local work. */
    var shutdownDrainTimeout: Duration = 30.seconds
    /** Maximum time to wait after cancelling work owned by a lost assignment. */
    var processingCancellationTimeout: Duration = 30.seconds
    /** Overall deadline for automatic Kafka-client recovery after membership loss. */
    var recoveryTimeout: Duration = 120.seconds
    /** Delay between recoverable Kafka-client recreation attempts. */
    var recoveryRetryBackoff: Duration = 1.seconds

    /** Sets the periodic offset commit interval, with millisecond precision. */
    fun setCommitInterval(interval: JavaDuration) {
        commitIntervalMs = interval.toMillis()
    }

    fun setFreshnessMaxRecordAge(age: JavaDuration?) {
        freshnessMaxRecordAge = age?.toKotlinDuration()
    }

    fun setPartitionHandoffTimeout(timeout: JavaDuration) {
        partitionHandoffTimeout = timeout.toKotlinDuration()
    }

    fun setShutdownDrainTimeout(timeout: JavaDuration) {
        shutdownDrainTimeout = timeout.toKotlinDuration()
    }

    fun setProcessingCancellationTimeout(timeout: JavaDuration) {
        processingCancellationTimeout = timeout.toKotlinDuration()
    }

    fun setRecoveryTimeout(timeout: JavaDuration) {
        recoveryTimeout = timeout.toKotlinDuration()
    }

    fun setRecoveryRetryBackoff(backoff: JavaDuration) {
        recoveryRetryBackoff = backoff.toKotlinDuration()
    }

    /**
     * Dispatcher used for the main user-defined record handler.
     *
     * The application retains ownership of this dispatcher and must close it when appropriate.
     */
    var processingDispatcher: CoroutineDispatcher = Dispatchers.Default

    /**
     * Retry policy applied to the main business handler.
     */
    var retryPolicy: RetryPolicy = RetryPolicy.none()

    /**
     * Metrics sink used to observe runtime activity and failures.
     */
    @Suppress("UNCHECKED_CAST")
    var metrics: ConsumerMetrics<K, V> = ConsumerMetrics.NOOP as ConsumerMetrics<K, V>

    /**
     * Optional context wrapper applied around user record processing callbacks.
     */
    var recordProcessingContext: RecordProcessingContext<K, V>? = null

    /**
     * Fallback callback invoked after handler retries are exhausted.
     */
    var processingFailureHandler: ProcessingFailureHandler<K, V> = ProcessingFailureHandler.skip()

    /**
     * Parent coroutine context used for lifecycle and cancellation propagation.
     */
    var parentContext: CoroutineContext = Dispatchers.Default

    private var topics: List<String>? = null
    private var topicsPattern: Pattern? = null
    private var handler: KafkaRecordHandler<K, V>? = null
    private var runtimeExtension:
        ((ConsumerRuntimeFactory<K, V>, Map<String, Any?>) -> CoroutinesKafkaConsumer<K, V>)? = null

    /**
     * Subscribes the consumer to the provided topic names.
     */
    fun topics(vararg names: String) {
        topics = names.toList()
        topicsPattern = null
    }

    /**
     * Subscribes the consumer to the provided topic names.
     */
    fun topics(names: List<String>) {
        topics = names.toList()
        topicsPattern = null
    }

    /**
     * Subscribes the consumer using a topic name pattern.
     */
    fun topicsPattern(pattern: Pattern) {
        topicsPattern = pattern
        topics = null
    }

    /**
     * Configures a callback invoked after the processing retry policy is exhausted.
     */
    fun onProcessingFailure(handler: suspend (ConsumerRecord<K, V>, Throwable) -> Unit) {
        processingFailureHandler = ProcessingFailureHandler(handler)
    }

    /**
     * Configures the main business handler for deserialized Kafka records.
     */
    fun handle(handler: suspend (ConsumerRecord<K, V>) -> Unit) {
        this.handler = KafkaRecordHandler(handler)
    }

    /**
     * Processes each record synchronously on the configured processing dispatcher.
     * Cancellation thrown by an external operation follows the retry and failure policy as a [CompletionException].
     */
    fun handleSync(handler: Consumer<in ConsumerRecord<K, V>>) {
        handleJava { record -> handler.accept(record) }
    }

    /**
     * Waits for the handler's stage before finishing record processing.
     * Exceptional completion, including cancellation of the stage, follows the retry and failure
     * policy. Stage cancellation is reported as a [CompletionException] with its original cause.
     * During CKC cancellation, the pipeline remains active until the stage settles. The runtime
     * still applies [processingCancellationTimeout] when waiting for a lost partition.
     */
    fun handleAsync(handler: Function<in ConsumerRecord<K, V>, out CompletionStage<*>>) {
        handleJava { record ->
            val stage = handler.apply(record)
            // Cancelling a CompletableFuture view of the stage can leave the Java operation running.
            withContext(NonCancellable) { stage.await() }
        }
    }

    private fun handleJava(handler: suspend (ConsumerRecord<K, V>) -> Unit) {
        handle { record ->
            val context = currentCoroutineContext()
            context.ensureActive()
            try {
                handler(record)
            } catch (error: Throwable) {
                if (error.isFatalJvmError()) throw error
                context.ensureActive()
                if (error is CancellationException) {
                    throw CompletionException("Kafka record handler was cancelled", error)
                }
                throw error
            }
            context.ensureActive()
        }
    }

    /**
     * Registers the single runtime extension for this builder. It receives a factory snapshot and
     * the main Kafka properties at build time. Return the main consumer and attach any coordinating
     * lifecycle before it starts. The extension owns auxiliary runtimes and their cleanup.
     */
    fun extendRuntime(
        extension: (ConsumerRuntimeFactory<K, V>, Map<String, Any?>) -> CoroutinesKafkaConsumer<K, V>
    ) {
        check(runtimeExtension == null) { "A consumer runtime extension is already configured" }
        runtimeExtension = extension
    }

    /** Builds a consumer from the supplied Kafka client properties. Call [CoroutinesKafkaConsumer.start] to start it. */
    fun build(consumerProperties: Map<String, Any?>): CoroutinesKafkaConsumer<K, V> =
        runtimeExtension?.invoke(runtimeFactory(), consumerProperties.toMap())
            ?: buildSubscribed(consumerProperties, localRecordInterceptor())

    /** Captures a snapshot of the subscription, handler, metrics, and policies for extension runtime creation. */
    fun runtimeFactory(): ConsumerRuntimeFactory<K, V> = snapshot().RuntimeFactory()

    /** Assembles runtimes from the private, captured builder snapshot. */
    private inner class RuntimeFactory : ConsumerRuntimeFactory<K, V> {
        override val subscribedTopics: List<String>? = topics?.toList()
        override val metrics: ConsumerMetrics<K, V> = this@CoroutinesKafkaConsumerBuilder.metrics

        override fun acceptsRemoteDiscard(record: ConsumerRecord<K, V>, reason: RecordDropReason): Boolean =
            when (reason) {
                RecordDropReason.QUEUE_OVERFLOW -> processingMode == ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST
                RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD,
                RecordDropReason.NEW_KEY_QUEUE_FULL -> processingMode == ProcessingMode.FRESHNESS_FIRST_REPLACE_PENDING_BY_KEY
                RecordDropReason.STALE_AGE -> processingMode.isFreshnessFirst() &&
                    isStaleRecord(record.timestamp(), freshnessMaxRecordAge)
                RecordDropReason.ALREADY_PROCESSED,
                RecordDropReason.LIFECYCLE_DISCARD -> false
            }

        override fun subscribed(
            consumerProperties: Map<String, Any?>,
            interceptor: AdmittedRecordInterceptor<K, V>
        ): CoroutinesKafkaConsumer<K, V> = buildSubscribed(consumerProperties, interceptor)

        override fun assigned(
            consumerProperties: Map<String, Any?>,
            startOffsets: Map<TopicPartition, Long>,
            admission: RecordAdmission<K, V>?,
            metrics: ConsumerMetrics<K, V>,
            shutdownTimeout: Duration
        ): CoroutinesKafkaConsumer<K, V> {
            require(startOffsets.isNotEmpty() && startOffsets.values.all { it >= 0 }) {
                "Explicit assignment requires at least one partition and non-negative start offsets"
            }
            return buildRuntime(
                consumerProperties = consumerProperties,
                runtimeTopics = startOffsets.keys.map(TopicPartition::topic).distinct(),
                runtimePollLoops = 1,
                runtimeMetrics = metrics,
                runtimeShutdownTimeout = minOf(shutdownDrainTimeout, shutdownTimeout),
                admission = admission,
                fixedAssignment = startOffsets.toMap()
            )
        }
    }

    private fun snapshot(): CoroutinesKafkaConsumerBuilder<K, V> {
        val configuredHandler = requireNotNull(handler) { "Kafka record handler must be specified" }
        return CoroutinesKafkaConsumerBuilder<K, V>().also { copy ->
            copy.processingMode = processingMode
            copy.workerConcurrency = workerConcurrency
            copy.consumerPollLoopConcurrency = consumerPollLoopConcurrency
            copy.commitIntervalMs = commitIntervalMs
            copy.commitRecordsThreshold = commitRecordsThreshold
            copy.maxTrackedOffsetsPerPartition = maxTrackedOffsetsPerPartition
            copy.workChannelCapacity = workChannelCapacity
            copy.freshnessMaxRecordAge = freshnessMaxRecordAge
            copy.partitionHandoffTimeout = partitionHandoffTimeout
            copy.shutdownDrainTimeout = shutdownDrainTimeout
            copy.processingCancellationTimeout = processingCancellationTimeout
            copy.recoveryTimeout = recoveryTimeout
            copy.recoveryRetryBackoff = recoveryRetryBackoff
            copy.processingDispatcher = processingDispatcher
            copy.retryPolicy = retryPolicy
            copy.metrics = metrics
            copy.recordProcessingContext = recordProcessingContext
            copy.processingFailureHandler = processingFailureHandler
            copy.parentContext = parentContext
            copy.topics = topics
            copy.topicsPattern = topicsPattern
            copy.handler = configuredHandler
        }
    }

    private fun buildSubscribed(
        consumerProperties: Map<String, Any?>,
        interceptor: AdmittedRecordInterceptor<K, V>
    ): CoroutinesKafkaConsumer<K, V> {
        require((topics == null) != (topicsPattern == null)) {
            "Exactly one of topics or topicsPattern must be specified"
        }
        return buildRuntime(consumerProperties, topics, topicsPattern, interceptor = interceptor)
    }

    private fun buildRuntime(
        consumerProperties: Map<String, Any?>,
        runtimeTopics: List<String>?,
        pattern: Pattern? = null,
        runtimePollLoops: Int = consumerPollLoopConcurrency,
        runtimeMetrics: ConsumerMetrics<K, V> = metrics,
        runtimeShutdownTimeout: Duration = shutdownDrainTimeout,
        interceptor: AdmittedRecordInterceptor<K, V> = localRecordInterceptor(),
        admission: RecordAdmission<K, V>? = null,
        fixedAssignment: Map<TopicPartition, Long>? = null
    ): CoroutinesKafkaConsumer<K, V> {
        val configuredHandler = requireNotNull(handler) { "Kafka record handler must be specified" }
        return CoroutinesKafkaConsumer(
            consumerProperties = consumerProperties,
            processingMode = processingMode,
            workerConcurrency = workerConcurrency,
            consumerPollLoopConcurrency = runtimePollLoops,
            commitIntervalMs = commitIntervalMs,
            commitRecordsThreshold = commitRecordsThreshold,
            maxTrackedOffsetsPerPartition = maxTrackedOffsetsPerPartition,
            workChannelCapacity = workChannelCapacity,
            freshnessMaxRecordAge = freshnessMaxRecordAge,
            partitionHandoffTimeout = partitionHandoffTimeout,
            shutdownDrainTimeout = runtimeShutdownTimeout,
            processingCancellationTimeout = processingCancellationTimeout,
            recoveryTimeout = recoveryTimeout,
            recoveryRetryBackoff = recoveryRetryBackoff,
            processingDispatcher = processingDispatcher,
            retryPolicy = retryPolicy,
            metrics = runtimeMetrics,
            recordProcessingContext = recordProcessingContext,
            processingFailureHandler = processingFailureHandler,
            parentContext = parentContext,
            topics = runtimeTopics,
            topicsPattern = pattern,
            recordAdmission = admission,
            fixedAssignment = fixedAssignment,
            admittedRecordInterceptor = interceptor,
            handler = configuredHandler
        )
    }
}

/**
 * Creates a [CoroutinesKafkaConsumer] using a Kotlin DSL.
 *
 * Raw Kafka client properties are supplied separately, while consumer behaviour is configured inside [block].
 */
fun <K, V> coroutinesKafkaConsumer(
    consumerProperties: Map<String, Any?>,
    block: CoroutinesKafkaConsumerBuilder<K, V>.() -> Unit
): CoroutinesKafkaConsumer<K, V> =
    CoroutinesKafkaConsumerBuilder<K, V>()
        .apply(block)
        .build(consumerProperties)
