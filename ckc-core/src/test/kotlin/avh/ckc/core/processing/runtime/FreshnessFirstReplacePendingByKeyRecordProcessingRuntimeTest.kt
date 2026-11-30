package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordingMetrics
import avh.ckc.core.RetryPolicy
import avh.ckc.core.RetryRule
import avh.ckc.core.awaitFor
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.metrics.RecordHandoffReason
import avh.ckc.core.polling.partition.PartitionRegistry
import avh.ckc.core.processing.NoopProcessedRecordTracker
import avh.ckc.core.processing.PartitionProcessedRecordTracker
import avh.ckc.core.processing.ProcessedRecordTracker
import avh.ckc.core.typedTestRecord
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ChannelResult
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

class FreshnessFirstReplacePendingByKeyRecordProcessingRuntimeTest {
    @Test
    fun `when partition is revoked after replacement then audit preserves the queue drop reason`() {
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val oldPartition = TopicPartition("topic-a", 0)
        val newPartition = TopicPartition("topic-a", 1)
        val oldState = registry.onPartitionsAssigned(listOf(oldPartition)).single().apply { init(0L) }
        registry.onPartitionsAssigned(listOf(newPartition)).single().init(0L)
        val first = typedTestRecord(offset = 1L)
        val second = typedTestRecord(partition = 1, offset = 2L)
        val delegate = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        val tracker = object : ProcessedRecordTracker by delegate {
            override fun admitToQueue(record: ConsumerRecord<*, *>, enqueue: () -> Unit): Boolean {
                val admitted = delegate.admitToQueue(record, enqueue)
                if (record === second) {
                    oldState.revoke()
                    oldState.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
                }
                return admitted
            }
        }
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            metrics = metrics,
            handler = KafkaRecordHandler {},
            tracker = tracker
        )
        registry.observe(first, observeOffset = false, acceptOffset = true)
        oldState.markCommitted(first.offset())
        assertTrue(runtime.tryEmit(first))

        registry.observe(second, observeOffset = false, acceptOffset = true)
        assertTrue(runtime.tryEmit(second))

        assertEquals(first, metrics.dropped.single().record)
        assertEquals(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD, metrics.dropped.single().reason)
        assertTrue(metrics.handedOff.isEmpty())
        runtime.close(null)
    }

    @Test
    fun `when old owner emits after new owner queued the same key then the new record is processed`() = runBlocking {
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val old = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(16L) }
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            metrics = metrics,
            handler = KafkaRecordHandler {},
            tracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        )
        val late = typedTestRecord(offset = 16L)
        registry.observe(late, observeOffset = false, acceptOffset = true)

        val current = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(16L) }
        old.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
        val newRecord = typedTestRecord(offset = 17L)
        registry.observe(newRecord, observeOffset = false, acceptOffset = true)
        assertTrue(runtime.tryEmit(newRecord))
        current.markCommitted(newRecord.offset())
        assertTrue(runtime.tryEmit(late))

        runtime.start { throw AssertionError(it) }
        withTimeout(2_000) { runtime.stop() }

        assertEquals(listOf(newRecord), metrics.processed.map { it.record })
        assertEquals(listOf(late), metrics.handedOff.map { it.record })
        assertTrue(metrics.dropped.isEmpty())
    }

    @Test
    fun `when initial send fails after concurrent replacement then cleanup reports the accepted successor`() = runBlocking {
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
        val metrics = RecordingMetrics<String, String>()
        val sending = CountDownLatch(1)
        val channelClosed = CountDownLatch(1)
        val allowSend = CountDownLatch(1)
        val allowCleanup = CountDownLatch(1)
        val runtime = FreshnessFirstReplacePendingByKeyRecordProcessingRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            freshnessMaxRecordAge = null,
            processingDispatcher = Dispatchers.Default,
            scope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
            metrics = metrics,
            handler = KafkaRecordHandler { error("closed records must not start") },
            retryPolicy = RetryPolicy.none(),
            processingFailureHandler = ProcessingFailureHandler.skip(),
            recordProcessingContext = null,
            processedRecordTracker = PartitionProcessedRecordTracker(registry, trackOffsets = false),
            workChannelFactory = { capacity, onUndelivered ->
                val delegate = Channel(capacity, onUndeliveredElement = onUndelivered)
                object : Channel<FreshnessFirstReplacePendingByKeyRecordProcessingRuntime.Envelope<String, String>> by delegate {
                    override fun trySend(
                        element: FreshnessFirstReplacePendingByKeyRecordProcessingRuntime.Envelope<String, String>
                    ): ChannelResult<Unit> {
                        sending.countDown()
                        check(allowSend.await(5, TimeUnit.SECONDS))
                        return delegate.trySend(element)
                    }

                    override fun close(cause: Throwable?): Boolean {
                        val closed = delegate.close(cause)
                        channelClosed.countDown()
                        check(allowCleanup.await(5, TimeUnit.SECONDS))
                        return closed
                    }
                }
            }
        )
        val original = typedTestRecord(offset = 1L)
        val successor = typedTestRecord(offset = 2L)
        registry.observe(original, observeOffset = false, acceptOffset = true)
        val first = async(Dispatchers.IO) { runtime.tryEmit(original) }
        try {
            assertTrue(sending.await(2, TimeUnit.SECONDS))
            registry.observe(successor, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(successor))
            state.revoke()
            state.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
            val close = async(Dispatchers.IO) { runtime.close(null) }
            try {
                assertTrue(channelClosed.await(2, TimeUnit.SECONDS))
                allowSend.countDown()
                assertTrue(withTimeout(2_000) { first.await() })
                assertEquals(listOf(original), metrics.dropped.map { it.record })
                assertEquals(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD, metrics.dropped.single().reason)
                assertEquals(listOf(successor), metrics.handedOff.map { it.record })
                assertEquals(0, runtime.stateSnapshot().workQueueSize)
            } finally {
                allowCleanup.countDown()
                withTimeout(2_000) { close.await() }
            }
            assertEquals(1, metrics.handedOff.size)
        } finally {
            allowSend.countDown()
            allowCleanup.countDown()
        }
    }

    @Test
    fun `when a revoked pipeline cannot retry then its outcome waits for the final commit`() = runBlocking {
        for (commitSucceeded in listOf(true, false)) {
            val partition = TopicPartition("topic-a", 0)
            val registry = PartitionRegistry(tracksProcessedOffsets = false)
            val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
            val metrics = RecordingMetrics<String, String>()
            val started = CompletableDeferred<Unit>()
            val release = CompletableDeferred<Unit>()
            val record = typedTestRecord(offset = 1L)
            val runtime = freshnessByKeyRuntime(
                workerConcurrency = 1,
                workChannelCapacity = 4,
                metrics = metrics,
                handler = KafkaRecordHandler {
                    started.complete(Unit)
                    release.await()
                    error("retryable")
                },
                tracker = PartitionProcessedRecordTracker(registry, trackOffsets = false),
                retryPolicy = RetryPolicy.of(RetryRule.of<IllegalStateException>(maxRetries = 1, delay = 1.seconds))
            )
            runtime.start { throw AssertionError(it) }
            registry.observe(record, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(record))
            withTimeout(2_000) { started.await() }
            checkNotNull(registry.partitionStateFor(partition)).revoke()
            release.complete(Unit)
            withTimeout(2_000) { runtime.stop() }
            assertTrue(metrics.dropped.isEmpty())
            assertTrue(metrics.handedOff.isEmpty())
            assertTrue(metrics.failed.isEmpty())

            if (commitSucceeded) state.markCommitted(1L)
            state.lease.end(RecordHandoffReason.CONSUMER_FAILED)
            if (commitSucceeded) {
                assertEquals(listOf(1L), metrics.dropped.map { it.record.offset() })
                assertEquals(RecordDropReason.LIFECYCLE_DISCARD, metrics.dropped.single().reason)
                assertTrue(metrics.handedOff.isEmpty())
            } else {
                assertTrue(metrics.dropped.isEmpty())
                assertEquals(listOf(1L), metrics.handedOff.map { it.record.offset() })
                assertEquals(RecordHandoffReason.CONSUMER_FAILED, metrics.handedOff.single().reason)
            }
        }
    }

    @Test
    fun `when terminal cleanup clears the queue then each record uses the old assignment commit frontier`() = runBlocking {
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler { error("closed records must not start") },
            tracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        )
        for (offset in 1L..2L) {
            val record = typedTestRecord(offset = offset, key = "key-$offset")
            registry.observe(record, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(record))
        }
        state.markCommitted(1L)
        registry.cancelAllActive()
        runtime.close(IllegalStateException("consumer failed"))
        state.lease.end(RecordHandoffReason.CONSUMER_FAILED)
        withTimeout(2_000) { runtime.stop() }

        assertEquals(listOf(1L), metrics.dropped.map { it.record.offset() })
        assertEquals(RecordDropReason.LIFECYCLE_DISCARD, metrics.dropped.single().reason)
        assertEquals(listOf(2L), metrics.handedOff.map { it.record.offset() })
        assertEquals(RecordHandoffReason.CONSUMER_FAILED, metrics.handedOff.single().reason)
        assertEquals(0, runtime.stateSnapshot().workQueueSize)
    }

    @Test
    fun `when partition loss cancels active records then only the previously committed offset is dropped`() = runBlocking {
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
        val metrics = RecordingMetrics<String, String>()
        val started = CopyOnWriteArrayList<Long>()
        val release = CompletableDeferred<Unit>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 2,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler {
                started += it.offset()
                release.await()
            },
            tracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        )
        runtime.start { throw AssertionError(it) }
        for (offset in 1L..2L) {
            val record = typedTestRecord(offset = offset, key = "key-$offset")
            registry.observe(record, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(record))
        }
        try {
            awaitFor(2_000L, 10L) { true.takeIf { started.size == 2 } }
            state.markCommitted(1L)
            checkNotNull(registry.partitionStateFor(partition)).revoke()
            state.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
            registry.cancelActive(setOf(state.lease))
            awaitFor(2_000L, 10L) { true.takeIf { metrics.dropped.size + metrics.handedOff.size == 2 } }

            assertEquals(listOf(1L), metrics.dropped.map { it.record.offset() })
            assertEquals(RecordDropReason.LIFECYCLE_DISCARD, metrics.dropped.single().reason)
            assertEquals(listOf(2L), metrics.handedOff.map { it.record.offset() })
            assertEquals(RecordHandoffReason.ASSIGNMENT_ENDED, metrics.handedOff.single().reason)
            assertTrue(metrics.processed.isEmpty())
            assertTrue(metrics.failed.isEmpty())
        } finally {
            release.complete(Unit)
            withTimeout(2_000) { runtime.stop() }
        }
    }

    @Test
    fun `when replay replaces a queued record from the previous assignment then only replay is processed`() = runBlocking {
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler {},
            tracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        )
        val old = typedTestRecord(offset = 1L)
        registry.observe(old, observeOffset = false, acceptOffset = true)
        assertTrue(runtime.tryEmit(old))

        checkNotNull(registry.partitionStateFor(partition)).revoke()
        state.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
        registry.onPartitionsAssigned(listOf(partition)).single().init(0L, forceReset = true)

        val replay = typedTestRecord(offset = 1L)
        registry.observe(replay, observeOffset = false, acceptOffset = true)
        assertTrue(runtime.tryEmit(replay))
        runtime.start { throw AssertionError(it) }
        withTimeout(2_000) { runtime.stop() }

        assertEquals(listOf(old), metrics.handedOff.map { it.record })
        assertEquals(listOf(replay), metrics.processed.map { it.record })
        assertTrue(metrics.dropped.isEmpty())
    }

    @Test
    fun `when handler fails during graceful drain then runtime failure is reported`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val failure = CompletableDeferred<Throwable>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            metrics = RecordingMetrics(),
            handler = KafkaRecordHandler {
                entered.complete(Unit)
                release.await()
                throw CancellationException("failed while draining")
            }
        )
        runtime.start { failure.complete(it) }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 1L, key = "key-a")))
        withTimeout(2_000) { entered.await() }

        // UNDISPATCHED reaches stop()'s drain wait before the handler is released.
        val stop = launch(start = CoroutineStart.UNDISPATCHED) { runtime.stop() }
        release.complete(Unit)

        assertEquals("failed while draining", withTimeout(2_000) { failure.await() }.message)
        withTimeout(2_000) { stop.join() }
    }

    @Test
    fun `when same key successor is queued then another worker waits for the in-flight record`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val secondStarted = CompletableDeferred<Unit>()
        val otherKeyProcessed = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 2,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                } else if (record.offset() == 2L) {
                    secondStarted.complete(Unit)
                } else {
                    otherKeyProcessed.complete(Unit)
                }
                if (record.key() == "hot-key") {
                    processedOffsets += record.offset()
                }
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 1L, key = "hot-key")))
        withTimeout(2_000) { firstStarted.await() }

        assertTrue(runtime.tryEmit(typedTestRecord(offset = 2L, key = "hot-key")))
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 3L, key = "other-key")))
        withTimeout(2_000) { otherKeyProcessed.await() }
        assertFalse(secondStarted.isCompleted)

        releaseFirst.complete(Unit)
        withTimeout(2_000) { secondStarted.await() }
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 2L), processedOffsets.toList())
        assertTrue(metrics.dropped.isEmpty())
    }

    @Test
    fun `when same key record is already queued then newer record replaces it`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                }
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 1L, key = "hot-key")))
        withTimeout(2_000) { firstStarted.await() }

        assertTrue(runtime.tryEmit(typedTestRecord(offset = 2L, key = "hot-key")))
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 3L, key = "hot-key")))

        releaseFirst.complete(Unit)
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 3L), processedOffsets.toList())
        assertEquals(listOf(2L), metrics.dropped.map { it.record.offset() })
        assertEquals(
            listOf(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD),
            metrics.dropped.map { it.reason }
        )
    }

    @Test
    fun `when equal byte array key is already queued then newer record replaces it`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<ByteArray, String>()
        val runtime = byteArrayFreshnessByKeyRuntime(
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                }
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(byteArrayKeyRecord(offset = 1L, key = byteArrayOf(9))))
        withTimeout(2_000) { firstStarted.await() }
        assertTrue(runtime.tryEmit(byteArrayKeyRecord(offset = 2L, key = byteArrayOf(1, 2))))
        assertTrue(runtime.tryEmit(byteArrayKeyRecord(offset = 3L, key = byteArrayOf(1, 2))))

        releaseFirst.complete(Unit)
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 3L), processedOffsets.toList())
        assertEquals(listOf(2L), metrics.dropped.map { it.record.offset() })
        assertEquals(
            listOf(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD),
            metrics.dropped.map { it.reason }
        )
    }

    @Test
    fun `when queued key capacity is full then incoming new key record is dropped`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                }
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 1L, key = "key-a")))
        withTimeout(2_000) { firstStarted.await() }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 2L, key = "key-b")))
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 3L, key = "key-c")))

        releaseFirst.complete(Unit)
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 2L), processedOffsets.toList())
        assertEquals(listOf(3L), metrics.dropped.map { it.record.offset() })
        assertEquals(listOf(RecordDropReason.NEW_KEY_QUEUE_FULL), metrics.dropped.map { it.reason })
    }

    @Test
    fun `when queued key capacity is full then existing queued key can still be replaced`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                }
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 1L, key = "key-a")))
        withTimeout(2_000) { firstStarted.await() }
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 2L, key = "key-b")))
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 3L, key = "key-b")))
        assertTrue(runtime.tryEmit(typedTestRecord(offset = 4L, key = "key-c")))

        releaseFirst.complete(Unit)
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 3L), processedOffsets.toList())
        assertEquals(listOf(2L, 4L), metrics.dropped.map { it.record.offset() })
        assertEquals(
            listOf(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD, RecordDropReason.NEW_KEY_QUEUE_FULL),
            metrics.dropped.map { it.reason }
        )
    }

    @Test
    fun `when null key records are queued then they share one freshness lane`() = runBlocking {
        val firstStarted = CompletableDeferred<Unit>()
        val releaseFirst = CompletableDeferred<Unit>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val metrics = RecordingMetrics<String, String>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                if (record.offset() == 1L) {
                    firstStarted.complete(Unit)
                    releaseFirst.await()
                }
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(runtime.tryEmit(nullableKeyRecord(offset = 1L)))
        withTimeout(2_000) { firstStarted.await() }
        assertTrue(runtime.tryEmit(nullableKeyRecord(offset = 2L)))
        assertTrue(runtime.tryEmit(nullableKeyRecord(offset = 3L)))

        releaseFirst.complete(Unit)
        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            processedOffsets.takeIf { it.size == 2 }
        }
        runtime.stop()

        assertEquals(listOf(1L, 3L), processedOffsets.toList())
        assertEquals(listOf(2L), metrics.dropped.map { it.record.offset() })
        assertEquals(
            listOf(RecordDropReason.REPLACED_BY_NEWER_KEY_RECORD),
            metrics.dropped.map { it.reason }
        )
    }

    @Test
    fun `when queued key record is older than max age then it is dropped before handler`() = runBlocking {
        val metrics = RecordingMetrics<String, String>()
        val processedOffsets = CopyOnWriteArrayList<Long>()
        val runtime = freshnessByKeyRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            freshnessMaxRecordAge = 10.seconds,
            metrics = metrics,
            handler = KafkaRecordHandler { record ->
                processedOffsets += record.offset()
            }
        )

        runtime.start { throw it }
        assertTrue(
            runtime.tryEmit(
                typedTestRecord(
                    offset = 1L,
                    timestamp = System.currentTimeMillis() - 20_000L,
                    key = "key-1",
                    value = "value-1"
                )
            )
        )

        awaitFor(timeoutMillis = 2_000, pauseMillis = 10) {
            metrics.dropped.singleOrNull()
        }
        runtime.stop()

        assertEquals(emptyList<Long>(), processedOffsets.toList())
        assertEquals(listOf(1L), metrics.dropped.map { it.record.offset() })
        assertEquals(listOf(RecordDropReason.STALE_AGE), metrics.dropped.map { it.reason })
    }

    private fun freshnessByKeyRuntime(
        workerConcurrency: Int,
        workChannelCapacity: Int,
        freshnessMaxRecordAge: Duration? = null,
        metrics: ConsumerMetrics<String, String>,
        handler: KafkaRecordHandler<String, String>,
        tracker: ProcessedRecordTracker = NoopProcessedRecordTracker,
        retryPolicy: RetryPolicy = RetryPolicy.none()
    ): FreshnessFirstReplacePendingByKeyRecordProcessingRuntime<String, String> =
        FreshnessFirstReplacePendingByKeyRecordProcessingRuntime(
            workerConcurrency = workerConcurrency,
            workChannelCapacity = workChannelCapacity,
            freshnessMaxRecordAge = freshnessMaxRecordAge,
            processingDispatcher = Dispatchers.Default,
            scope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
            metrics = metrics,
            handler = handler,
            retryPolicy = retryPolicy,
            processingFailureHandler = ProcessingFailureHandler.skip(),
            recordProcessingContext = null,
            processedRecordTracker = tracker
        )

    private fun nullableKeyRecord(offset: Long): ConsumerRecord<String, String> =
        ConsumerRecord("topic-a", 0, offset, null, "value-$offset")

    private fun byteArrayFreshnessByKeyRuntime(
        metrics: ConsumerMetrics<ByteArray, String>,
        handler: KafkaRecordHandler<ByteArray, String>
    ): FreshnessFirstReplacePendingByKeyRecordProcessingRuntime<ByteArray, String> =
        FreshnessFirstReplacePendingByKeyRecordProcessingRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 4,
            freshnessMaxRecordAge = null,
            processingDispatcher = Dispatchers.Default,
            scope = CoroutineScope(SupervisorJob() + Dispatchers.Default),
            metrics = metrics,
            handler = handler,
            retryPolicy = RetryPolicy.none(),
            processingFailureHandler = ProcessingFailureHandler.skip(),
            recordProcessingContext = null,
            processedRecordTracker = NoopProcessedRecordTracker
        )

    private fun byteArrayKeyRecord(offset: Long, key: ByteArray): ConsumerRecord<ByteArray, String> =
        ConsumerRecord("topic-a", 0, offset, key, "value-$offset")
}
