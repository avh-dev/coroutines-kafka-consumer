package avh.ckc.core.processing.runtime

import avh.ckc.core.KafkaRecordHandler
import avh.ckc.core.ProcessingFailureHandler
import avh.ckc.core.RecordingMetrics
import avh.ckc.core.RetryPolicy
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.metrics.RecordHandoffReason
import avh.ckc.core.polling.partition.PartitionRegistry
import avh.ckc.core.processing.PartitionProcessedRecordTracker
import avh.ckc.core.typedTestRecord
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.test.StandardTestDispatcher
import org.apache.kafka.common.TopicPartition
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class FreshnessFirstDropOldestRecordProcessingRuntimeTest {
    @Test
    fun `when old owner emits into full buffer then the new owner keeps its record`() {
        val dispatcher = StandardTestDispatcher()
        val parent = Job()
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val old = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(16L) }
        val metrics = RecordingMetrics<String, String>()
        val runtime = FreshnessFirstDropOldestRecordProcessingRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            freshnessMaxRecordAge = null,
            processingDispatcher = dispatcher,
            scope = CoroutineScope(parent + dispatcher),
            metrics = metrics,
            handler = KafkaRecordHandler {},
            retryPolicy = RetryPolicy.none(),
            processingFailureHandler = ProcessingFailureHandler.skip(),
            recordProcessingContext = null,
            processedRecordTracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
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
        dispatcher.scheduler.runCurrent()
        runtime.close(null)
        dispatcher.scheduler.runCurrent()

        assertEquals(listOf(newRecord), metrics.processed.map { it.record })
        assertEquals(listOf(late), metrics.handedOff.map { it.record })
        assertTrue(metrics.dropped.isEmpty())
        assertEquals(0, runtime.stateSnapshot().workQueueSize)
    }

    @Test
    fun `when a signaled worker is cancelled before resuming then its record follows the commit outcome`() {
        for (committed in listOf(false, true)) {
            val dispatcher = StandardTestDispatcher()
            val parent = Job()
            val partition = TopicPartition("topic-a", 0)
            val registry = PartitionRegistry(tracksProcessedOffsets = false)
            val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
            val metrics = RecordingMetrics<String, String>()
            val runtime = FreshnessFirstDropOldestRecordProcessingRuntime(
                workerConcurrency = 1,
                workChannelCapacity = 1,
                freshnessMaxRecordAge = null,
                processingDispatcher = dispatcher,
                scope = CoroutineScope(parent + dispatcher),
                metrics = metrics,
                handler = KafkaRecordHandler { error("cancelled worker must not start processing") },
                retryPolicy = RetryPolicy.none(),
                processingFailureHandler = ProcessingFailureHandler.skip(),
                recordProcessingContext = null,
                processedRecordTracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
            )
            runtime.start(runtime::close)
            dispatcher.scheduler.runCurrent()
            val record = typedTestRecord(offset = 1L)
            registry.observe(record, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(record))
            if (committed) state.markCommitted(record.offset())
            parent.cancel()
            dispatcher.scheduler.runCurrent()
            state.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)

            if (committed) {
                assertEquals(listOf(record), metrics.dropped.map { it.record })
                assertEquals(RecordDropReason.LIFECYCLE_DISCARD, metrics.dropped.single().reason)
                assertTrue(metrics.handedOff.isEmpty())
            } else {
                assertEquals(listOf(record), metrics.handedOff.map { it.record })
                assertEquals(RecordHandoffReason.ASSIGNMENT_ENDED, metrics.handedOff.single().reason)
                assertTrue(metrics.dropped.isEmpty())
            }
            assertEquals(0, runtime.stateSnapshot().workQueueSize)
        }
    }

    @Test
    fun `when the buffer is full then enqueue evicts its oldest record`() {
        val dispatcher = StandardTestDispatcher()
        val parent = Job()
        val partition = TopicPartition("topic-a", 0)
        val registry = PartitionRegistry(tracksProcessedOffsets = false)
        val state = registry.onPartitionsAssigned(listOf(partition)).single().apply { init(0L) }
        val metrics = RecordingMetrics<String, String>()
        val runtime = FreshnessFirstDropOldestRecordProcessingRuntime(
            workerConcurrency = 1,
            workChannelCapacity = 1,
            freshnessMaxRecordAge = null,
            processingDispatcher = dispatcher,
            scope = CoroutineScope(parent + dispatcher),
            metrics = metrics,
            handler = KafkaRecordHandler {},
            retryPolicy = RetryPolicy.none(),
            processingFailureHandler = ProcessingFailureHandler.skip(),
            recordProcessingContext = null,
            processedRecordTracker = PartitionProcessedRecordTracker(registry, trackOffsets = false)
        )
        val oldest = typedTestRecord(offset = 1L)
        val newest = typedTestRecord(offset = 2L)
        for (record in listOf(oldest, newest)) {
            registry.observe(record, observeOffset = false, acceptOffset = true)
            assertTrue(runtime.tryEmit(record))
        }
        assertEquals(listOf(oldest), metrics.dropped.map { it.record })
        assertEquals(RecordDropReason.QUEUE_OVERFLOW, metrics.dropped.single().reason)
        runtime.start { throw AssertionError(it) }
        dispatcher.scheduler.runCurrent()
        assertEquals(listOf(newest), metrics.processed.map { it.record })
        runtime.close(null)
        state.lease.end(RecordHandoffReason.ASSIGNMENT_ENDED)
        dispatcher.scheduler.runCurrent()
        assertEquals(0, runtime.stateSnapshot().workQueueSize)
    }
}
