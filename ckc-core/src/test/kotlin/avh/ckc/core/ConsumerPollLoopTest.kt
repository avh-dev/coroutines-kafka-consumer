package avh.ckc.core

import avh.ckc.core.extension.ConsumerBackpressureObserver
import avh.ckc.core.extension.RecordAdmission
import avh.ckc.core.metrics.BackpressureAction
import avh.ckc.core.metrics.RecordDropReason
import avh.ckc.core.metrics.RecordHandoffReason
import avh.ckc.core.polling.partition.PartitionState
import avh.ckc.core.polling.partition.offset.OffsetTracker
import avh.ckc.core.polling.partition.offset.OffsetTrackerMetadata
import avh.ckc.core.polling.partition.offset.OffsetTrackerMetadataContext
import avh.ckc.core.polling.partition.offset.OffsetTrackerSnapshot
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.cancel
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.KafkaException
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TimeoutException
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Nested
import org.junit.jupiter.api.Test
import org.mockito.Mockito.inOrder
import org.mockito.Mockito.never
import org.mockito.Mockito.timeout
import org.mockito.kotlin.any
import org.mockito.kotlin.argThat
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doNothing
import org.mockito.kotlin.doThrow
import org.mockito.kotlin.eq
import org.mockito.kotlin.times
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever

class ConsumerPollLoopTest {

    @Test
    fun `when poll loops are repeatedly created and released then dispatcher threads terminate`() = runBlocking {
        val releasedThreads = mutableListOf<Thread>()

        repeat(3) {
            val pollThread = AtomicReference<Thread?>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 1,
                pollAnswer = {
                    pollThread.compareAndSet(null, Thread.currentThread())
                    emptyRecords()
                }
            )
            val job = fixture.start()
            val thread = awaitFor(2_000L, 10L) { pollThread.get() }

            job.cancel()
            job.join()
            fixture.loop.releaseResources()
            fixture.loop.releaseResources()
            awaitFor(2_000L, 10L) { true.takeIf { !thread.isAlive } }
            releasedThreads += thread
        }

        assertTrue(releasedThreads.none(Thread::isAlive))
    }

    @Nested
    inner class FRESHNESS_FIRST_DROP_OLDEST {

        @Test
        fun `when loss arrives after reassignment then only the old poll loop loses its lease`() = runBlocking {
            val mode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST
            val oldRecord = record(offset = 16L)
            val newRecord = record(offset = 17L)
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val triggerLoss = AtomicBoolean(false)
            val oldPoll = AtomicBoolean(true)
            val old = PollLoopFixture(
                processingMode = mode,
                workChannelCapacity = 1,
                listenerRef = listener,
                pollAnswer = {
                    when {
                        triggerLoss.compareAndSet(true, false) -> {
                            checkNotNull(listener.get()).onPartitionsLost(setOf(topicPartition))
                            emptyRecords()
                        }
                        oldPoll.compareAndSet(true, false) -> recordsOf(topicPartition, oldRecord)
                        else -> emptyRecords()
                    }
                }
            )
            val newPoll = AtomicBoolean(true)
            val replacement = PollLoopFixture(
                processingMode = mode,
                workChannelCapacity = 1,
                pollLoopId = 2,
                sharePartitionRegistryWith = old,
                pollAnswer = {
                    if (newPoll.compareAndSet(true, false)) recordsOf(topicPartition, newRecord) else emptyRecords()
                }
            )
            val oldJob = old.start()
            val newPipeline = Job()
            try {
                withTimeout(2_000) { old.workChannel.receive() }
                val oldOutcome = CompletableDeferred<RecordHandoffReason?>()
                old.registry.reportFreshnessAssignmentEnd(oldRecord) { oldOutcome.complete(it) }
                val replacementJob = replacement.start()
                try {
                    withTimeout(2_000) { replacement.workChannel.receive() }
                    assertTrue(old.registry.tryStart(newRecord))
                    old.registry.attach(newRecord, newPipeline)
                    val newOutcome = CompletableDeferred<RecordHandoffReason?>()
                    old.registry.reportFreshnessAssignmentEnd(newRecord) { newOutcome.complete(it) }
                    triggerLoss.set(true)

                    assertEquals(RecordHandoffReason.ASSIGNMENT_ENDED, withTimeout(2_000) { oldOutcome.await() })
                    // The loss callback still has to cancel old pipelines after reporting their outcomes.
                    verify(old.consumer, timeout(2_000)).close(any<Duration>())
                    assertTrue(newPipeline.isActive)
                    assertTrue(old.registry.hasCurrentAssignment(newRecord))
                    assertFalse(newOutcome.isCompleted)
                    old.registry.finish(newRecord)

                    withTimeout(2_000) { replacement.prepareForShutdown().await() }
                    withTimeout(2_000) { replacement.finalizeShutdown().await() }
                    replacement.awaitDeadlineBoundedFreshnessCommit(17L)
                    assertEquals(null, withTimeout(2_000) { newOutcome.await() })
                } finally {
                    replacementJob.cancel()
                    replacementJob.join()
                    replacement.loop.releaseResources()
                }
            } finally {
                newPipeline.cancel()
                oldJob.cancel()
                oldJob.join()
                old.loop.releaseResources()
            }
        }

        @Test
        fun `when old commit returns after reassignment then it confirms only the old lease`() = runBlocking {
            val mode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST
            val oldRecord = record(offset = 16L)
            val replay = record(offset = 16L)
            val commitStarted = CountDownLatch(1)
            val finishCommit = CountDownLatch(1)
            val oldPoll = AtomicBoolean(true)
            val old = PollLoopFixture(
                processingMode = mode,
                workChannelCapacity = 1,
                commitRecordsThreshold = 1,
                pollAnswer = {
                    if (oldPoll.compareAndSet(true, false)) recordsOf(topicPartition, oldRecord) else emptyRecords()
                }
            )
            doAnswer {
                commitStarted.countDown()
                check(finishCommit.await(5, TimeUnit.SECONDS))
                null
            }.whenever(old.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
            val newPoll = AtomicBoolean(true)
            val replacement = PollLoopFixture(
                processingMode = mode,
                workChannelCapacity = 1,
                pollLoopId = 2,
                sharePartitionRegistryWith = old,
                pollAnswer = {
                    if (newPoll.compareAndSet(true, false)) recordsOf(topicPartition, replay) else emptyRecords()
                }
            )
            val oldJob = old.start()
            try {
                assertTrue(commitStarted.await(2, TimeUnit.SECONDS))
                val oldOutcome = CompletableDeferred<RecordHandoffReason?>()
                old.registry.reportFreshnessAssignmentEnd(oldRecord) { oldOutcome.complete(it) }
                val replacementJob = replacement.start()
                try {
                    withTimeout(2_000) { replacement.workChannel.receive() }
                    val newOutcome = CompletableDeferred<RecordHandoffReason?>()
                    old.registry.reportFreshnessAssignmentEnd(replay) { newOutcome.complete(it) }
                    finishCommit.countDown()

                    assertEquals(null, withTimeout(2_000) { oldOutcome.await() })
                    assertFalse(newOutcome.isCompleted)
                    withTimeout(2_000) { replacement.prepareForShutdown().await() }
                    withTimeout(2_000) { replacement.finalizeShutdown().await() }
                    replacement.awaitDeadlineBoundedFreshnessCommit(16L)
                    assertEquals(null, withTimeout(2_000) { newOutcome.await() })
                } finally {
                    replacementJob.cancel()
                    replacementJob.join()
                    replacement.loop.releaseResources()
                }
            } finally {
                finishCommit.countDown()
                oldJob.cancel()
                oldJob.join()
                old.loop.releaseResources()
            }
        }

        @Test
        fun `when revoke commits the accepted stash offset then only that record is dropped`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val polls = AtomicInteger()
            val revoked = CountDownLatch(1)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                metrics = metrics,
                workChannelCapacity = 1,
                listenerRef = listener,
                admission = object : RecordAdmission<ByteArray, ByteArray> {
                    override fun shouldSkip(record: ConsumerRecord<ByteArray, ByteArray>) = false
                    override fun tryAcquire(record: ConsumerRecord<ByteArray, ByteArray>) = false
                },
                pollAnswer = {
                    when (polls.getAndIncrement()) {
                        0 -> recordsOf(topicPartition, record(offset = 16L), record(offset = 17L))
                        1 -> {
                            check(metrics.dropped.isEmpty())
                            checkNotNull(listener.get()).onPartitionsRevoked(setOf(topicPartition))
                            revoked.countDown()
                            emptyRecords()
                        }
                        else -> emptyRecords()
                    }
                }
            )
            val job = fixture.start()
            try {
                assertTrue(revoked.await(2, TimeUnit.SECONDS))
                fixture.awaitDeadlineBoundedFreshnessCommit(16L)
                assertEquals(listOf(16L), metrics.dropped.map { it.record.offset() })
                assertEquals(listOf(RecordDropReason.LIFECYCLE_DISCARD), metrics.dropped.map { it.reason })
                assertEquals(listOf(17L), metrics.handedOff.map { it.record.offset() })
                assertEquals(listOf(RecordHandoffReason.ASSIGNMENT_ENDED), metrics.handedOff.map { it.reason })
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `when shutdown tail polls a rejected record then lifecycle drop is suppressed`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val activePollEntered = CountDownLatch(1)
            val releaseActivePoll = CountDownLatch(1)
            val shutdownRecordReturned = AtomicBoolean(false)
            val foreign = record(offset = 41L).withRecordSet("other")
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                metrics = metrics,
                workChannelCapacity = 1,
                admission = sameRecordSet("recipient"),
                filterPausedPollRecords = false,
                pollAnswer = {
                    if (activePollEntered.count == 1L) {
                        activePollEntered.countDown()
                        check(releaseActivePoll.await(2, TimeUnit.SECONDS))
                        emptyRecords()
                    } else if (shutdownRecordReturned.compareAndSet(false, true)) {
                        recordsOf(topicPartition, foreign)
                    } else {
                        emptyRecords()
                    }
                }
            )
            val job = fixture.start()
            assertTrue(activePollEntered.await(2, TimeUnit.SECONDS))

            val ready = fixture.loop.prepareForShutdown()
            releaseActivePoll.countDown()
            withTimeout(2_000) { ready.await() }
            awaitFor(2_000L, 10L) {
                metrics.polls.firstOrNull { it.first == 1 }
            }

            assertTrue(metrics.dropped.isEmpty())
            assertTrue(fixture.workChannel.tryReceive().isFailure)

            fixture.loop.finalizeShutdown()
            withTimeout(2_000) { job.join() }
        }

        @Test
        fun `when FRESHNESS_FIRST_DROP_OLDEST loop polls records then they are sent to work channel`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 16,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 123L))
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            val received = withTimeout(2_000) { fixture.workChannel.receive() }

            assertEquals("topic-a", received.topic())
            assertEquals(0, received.partition())
            assertEquals(123L, received.offset())
            assertEquals("key", received.key()!!.decodeToString())
            assertEquals("value", received.value()!!.decodeToString())

            job.cancel()
            job.join()

            verify(fixture.consumer)
                .subscribe(eq(listOf("topic-a")), any<ConsumerRebalanceListener>())
            verify(fixture.consumer).close()
        }

        @Test
        fun `when freshness commit interval elapses then latest accepted position is committed before processing`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 16,
                commitIntervalMs = 25L,
                commitRecordsThreshold = 1_000,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 123L))
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            fixture.awaitFreshnessCommit(123L)
            assertEquals(123L, fixture.workChannel.tryReceive().getOrNull()?.offset())

            job.cancel()
            job.join()
        }

        @Test
        fun `when freshness record threshold is reached then intentionally dropped records are committed`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 1,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 3,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(
                            topicPartition,
                            record(offset = 101L),
                            record(offset = 102L),
                            record(offset = 103L)
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            fixture.awaitFreshnessCommit(103L)
            assertEquals(103L, withTimeout(2_000) { fixture.workChannel.receive() }.offset())

            job.cancel()
            job.join()
        }

        @Test
        fun `when freshness commit fails then accepted position is retried`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 4,
                commitIntervalMs = 25L,
                commitRecordsThreshold = 1,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 77L))
                    } else {
                        emptyRecords()
                    }
                }
            )
            doThrow(IllegalStateException("commit failed"))
                .doNothing()
                .whenever(fixture.consumer)
                .commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()

            verify(fixture.consumer, timeout(2_000).times(2)).commitSync(
                argThat<Map<TopicPartition, OffsetAndMetadata>> {
                    get(fixture.topicPartition)?.offset() == 78L
                }
            )
            awaitFor(2_000L, 10L) {
                fixture.registry.partitionStateFor(fixture.topicPartition)
                    ?.lastCommittedOffset
                    ?.takeIf { it == 77L }
            }

            job.cancel()
            job.join()
        }

        @Test
        fun `when freshness commits keep failing then retry requires another full record threshold`() = runBlocking {
            val batches = ConcurrentLinkedQueue<ConsumerRecords<ByteArray, ByteArray>>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 16,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 3,
                pollAnswer = { batches.poll() ?: emptyRecords() }
            )
            batches += recordsOf(
                fixture.topicPartition,
                record(offset = 0L),
                record(offset = 1L),
                record(offset = 2L)
            )
            doThrow(IllegalStateException("first commit failed"))
                .doThrow(IllegalStateException("second commit failed"))
                .whenever(fixture.consumer)
                .commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            fixture.awaitCommitAttempts(1)

            batches += recordsOf(
                fixture.topicPartition,
                record(offset = 3L),
                record(offset = 4L)
            )
            awaitFor(2_000L, 10L) {
                fixture.registry.partitionStateFor(fixture.topicPartition)
                    ?.acceptedRecordsPendingCommit()
                    ?.takeIf { it == 5L }
            }
            verify(fixture.consumer, times(1)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            batches += recordsOf(fixture.topicPartition, record(offset = 5L))
            fixture.awaitCommitAttempts(2)

            batches += recordsOf(fixture.topicPartition, record(offset = 6L))
            awaitFor(2_000L, 10L) {
                fixture.registry.partitionStateFor(fixture.topicPartition)
                    ?.acceptedRecordsPendingCommit()
                    ?.takeIf { it == 7L }
            }
            verify(fixture.consumer, times(2)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            job.cancel()
            job.join()
        }

        @Test
        fun `when freshness loop shuts down then accepted position receives a final commit`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 4,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 1_000,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 88L))
                    } else {
                        emptyRecords()
                    }
                }
            )
            val job = fixture.start()
            withTimeout(2_000) { fixture.workChannel.receive() }

            withTimeout(2_000) { fixture.loop.prepareForShutdown().await() }
            fixture.loop.finalizeShutdown()
            withTimeout(2_000) { job.join() }

            fixture.awaitDeadlineBoundedFreshnessCommit(88L)
        }

        @Test
        fun `when prepare for shutdown called in FRESHNESS_FIRST_DROP_OLDEST mode then ready signal completes`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 16,
                pollAnswer = {
                    Thread.sleep(50)
                    emptyRecords()
                }
            )

            val job = fixture.start()

            verify(fixture.consumer, timeout(2_000))
                .subscribe(eq(listOf("topic-a")), any<ConsumerRebalanceListener>())

            val readyForShutdown = fixture.loop.prepareForShutdown()

            withTimeout(2_000) { readyForShutdown.await() }
            verify(fixture.consumer, timeout(2_000)).wakeup()

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when FRESHNESS_FIRST_DROP_OLDEST channel overflows then oldest buffered records are dropped`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                workChannelCapacity = 1,
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(
                            topicPartition,
                            record(offset = 101L),
                            record(offset = 102L),
                            record(offset = 103L)
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()
            delay(100)

            val received = withTimeout(2_000) { fixture.workChannel.receive() }

            assertEquals(103L, received.offset())
            verify(fixture.consumer, never()).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
            verify(fixture.consumer, never()).pause(any())
            verify(fixture.consumer, never()).resume(any())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }
    }

    @Nested
    inner class AT_LEAST_ONCE_NO_ORDERING {

        @Test
        fun `when loading a committed position times out then close cannot reset the group offset`() = runBlocking {
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val groupOffset = AtomicLong(42L)
            val revokedOnClose = AtomicBoolean(false)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 1,
                listenerRef = listener,
                committedOffsets = mapOf(TopicPartition("topic-a", 0) to OffsetAndMetadata(groupOffset.get())),
                pollAnswer = { emptyRecords() }
            )
            whenever(fixture.consumer.committed(setOf(fixture.topicPartition)))
                .thenThrow(org.apache.kafka.common.errors.TimeoutException("could not load group offset"))
            doAnswer { invocation ->
                val offsets = invocation.getArgument<Map<TopicPartition, OffsetAndMetadata>>(0)
                groupOffset.set(offsets.getValue(fixture.topicPartition).offset())
                null
            }.whenever(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>(), any<Duration>())
            doAnswer {
                revokedOnClose.set(true)
                checkNotNull(listener.get()).onPartitionsRevoked(listOf(fixture.topicPartition))
                null
            }.whenever(fixture.consumer).close()

            val job = fixture.start()
            try {
                withTimeout(2_000) { job.join() }
                assertTrue(job.isCancelled)
                assertTrue(revokedOnClose.get())
                assertEquals(42L, groupOffset.get())
                verify(fixture.consumer, never()).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>(), any<Duration>())
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `when revoke discards a stashed rejected record then handoff is suppressed`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val pollNumber = AtomicInteger()
            val revoked = CountDownLatch(1)
            val occupyingRecord = record(offset = -1L)
            val own = record(offset = 16L).withRecordSet("recipient")
            val foreign = record(offset = 17L).withRecordSet("other")
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 1,
                initialChannelRecords = listOf(occupyingRecord),
                listenerRef = listener,
                admission = sameRecordSet("recipient"),
                pollAnswer = {
                    when (pollNumber.getAndIncrement()) {
                        0 -> recordsOf(topicPartition, own, foreign)
                        1 -> {
                            checkNotNull(listener.get()).onPartitionsRevoked(setOf(topicPartition))
                            revoked.countDown()
                            emptyRecords()
                        }
                        else -> emptyRecords()
                    }
                }
            )
            val job = fixture.start()

            assertTrue(revoked.await(2, TimeUnit.SECONDS))
            awaitFor(2_000L, 10L) {
                metrics.polls.firstOrNull { it.first == 2 }
            }

            assertEquals(listOf(own), metrics.handedOff.map { it.record })
            assertEquals(occupyingRecord, fixture.workChannel.tryReceive().getOrNull())
            assertFalse(fixture.registry.tryStart(own))
            assertFalse(fixture.registry.tryStart(foreign))

            job.cancel()
            job.join()
        }

        @Test
        fun `when poll fails then terminal completion releases shutdown readiness`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 16,
                pollAnswer = { throw IllegalStateException("poll failed") }
            )

            val job = fixture.start()
            withTimeout(2_000) { job.join() }

            withTimeout(2_000) { fixture.loop.prepareForShutdown().await() }

            assertTrue(job.isCancelled)
            verify(fixture.consumer).close()
        }

        @Test
        fun `when work channel is full in AT_LEAST_ONCE_NO_ORDERING mode then consumer is paused`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 2,
                assignmentPosition = 100L,
                initialChannelRecords = listOf(record(topic = "prefill", offset = 0L)),
                pollAnswer = {
                    recordsOf(
                        topicPartition,
                        record(offset = 123L),
                        record(offset = 124L, key = "key-2", value = "value-2")
                    )
                }
            )

            val job = fixture.start()

            fixture.awaitPause()

            val prefilled = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("prefill", prefilled.topic())

            val delivered = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("topic-a", delivered.topic())
            assertEquals(123L, delivered.offset())
            assertEquals(
                BackpressurePauseResumeCall(BackpressureAction.PAUSE, 1),
                metrics.backpressurePauseResume.first()
            )

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when stashed records are drained then consumer is resumed and poll batch tail is delivered in order`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 1,
                assignmentPosition = 100L,
                initialChannelRecords = listOf(record(topic = "prefill", offset = 0L)),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(
                            topicPartition,
                            record(offset = 123L),
                            record(offset = 124L, key = "key-2", value = "value-2")
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            fixture.awaitPause()

            val prefilled = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("prefill", prefilled.topic())

            val drained = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("topic-a", drained.topic())
            assertEquals(0, drained.partition())
            assertEquals(123L, drained.offset())

            val tail = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("topic-a", tail.topic())
            assertEquals(0, tail.partition())
            assertEquals(124L, tail.offset())
            fixture.registry.markProcessed(drained)
            fixture.registry.markProcessed(tail)
            assertEquals(25L, fixture.registry.partitionStateFor(fixture.topicPartition)!!.advanceAndGetPendingOffsetsCount())

            fixture.awaitResume()
            assertEquals(
                listOf(
                    BackpressurePauseResumeCall(BackpressureAction.PAUSE, 1),
                    BackpressurePauseResumeCall(BackpressureAction.RESUME, 1)
                ),
                metrics.backpressurePauseResume
            )

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when one tracker window fills then only that partition pauses and resumes after frontier advances`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val otherPartition = TopicPartition("topic-a", 1)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 16,
                maxTrackedOffsetsPerPartition = 128,
                additionalAssignmentPositions = mapOf(otherPartition to 0L),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        ConsumerRecords(
                            linkedMapOf(
                                topicPartition to listOf(record(offset = 0L), record(offset = 127L), record(offset = 128L)),
                                otherPartition to listOf(record(partition = 1, offset = 0L))
                            )
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val paused = CompletableDeferred<Set<TopicPartition>>()
            val resumed = CompletableDeferred<Set<TopicPartition>>()
            val assignments = AtomicInteger()
            fixture.registry.backpressureObserver = object : ConsumerBackpressureObserver {
                override fun onFirstAssignment() { assignments.incrementAndGet() }
                override fun onPaused(pollLoopId: Int, partitions: Set<TopicPartition>) { paused.complete(partitions) }
                override fun onResumed(pollLoopId: Int, partitions: Set<TopicPartition>) { resumed.complete(partitions) }
            }
            val job = fixture.start()
            verify(fixture.consumer, timeout(2_000)).pause(eq(setOf(fixture.topicPartition)))
            assertEquals(setOf(fixture.topicPartition), withTimeout(2_000) { paused.await() })
            assertEquals(1, assignments.get())

            val initiallyDelivered = List(3) { withTimeout(2_000) { fixture.workChannel.receive() } }
            assertEquals(listOf(0L, 127L), initiallyDelivered.filter { it.partition() == 0 }.map { it.offset() })
            assertEquals(listOf(0L), initiallyDelivered.filter { it.partition() == 1 }.map { it.offset() })

            fixture.registry.partitionStateFor(fixture.topicPartition)!!.apply {
                markProcessed(0L)
                markProcessed(127L)
            }

            assertEquals(128L, withTimeout(2_000) { fixture.workChannel.receive() }.offset())
            verify(fixture.consumer, timeout(2_000)).resume(eq(setOf(fixture.topicPartition)))
            assertEquals(setOf(fixture.topicPartition), withTimeout(2_000) { resumed.await() })

            job.cancel()
            job.join()
            verify(fixture.consumer).close()
        }

        @Test
        fun `new assignment inherits reserve pause and stash stays bounded across cooperative rebalance`() = runBlocking {
            val firstPartition = TopicPartition("topic-a", 0)
            val secondPartition = TopicPartition("topic-a", 1)
            val addedPartition = TopicPartition("topic-a", 2)
            val pollNumber = AtomicInteger()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 64,
                maxTrackedOffsetsPerPartition = 128,
                additionalAssignmentPositions = mapOf(secondPartition to 0L),
                pollAnswer = {
                    val partition = when (pollNumber.getAndIncrement()) {
                        0 -> firstPartition
                        1 -> secondPartition
                        2 -> addedPartition.also { assignAdditional(it, 0L) }
                        else -> null
                    }
                    if (partition == null) {
                        emptyRecords()
                    } else {
                        ConsumerRecords(
                            mapOf(
                                partition to buildList {
                                    add(record(partition = partition.partition(), offset = 0L))
                                    for (offset in 127L..135L) {
                                        add(record(partition = partition.partition(), offset = offset))
                                    }
                                }
                            )
                        )
                    }
                }
            )

            val job = fixture.start()
            verify(fixture.consumer, timeout(2_000)).pause(eq(setOf(firstPartition, secondPartition)))
            awaitFor(2_000L, 10L) {
                fixture.loop.maximumObservedStashSizeForTest.takeIf { it == 16 }
            }
            assertTrue(fixture.loop.maximumObservedStashSizeForTest <= 20)

            fixture.registry.partitionStateFor(firstPartition)!!.apply {
                markProcessed(0L)
                markProcessed(127L)
            }

            verify(fixture.consumer, timeout(2_000)).pause(eq(setOf(addedPartition)))
            assertTrue(fixture.loop.maximumObservedStashSizeForTest <= 20)
            verify(fixture.consumer, timeout(2_000)).resume(eq(setOf(firstPartition, addedPartition)))

            job.cancel()
            job.join()
            verify(fixture.consumer).close()
        }

        @Test
        fun `when queue frees then global pause releases partition without tracker pressure`() = runBlocking {
            val blockedPartition = TopicPartition("topic-a", 0)
            val unaffectedPartition = TopicPartition("topic-a", 1)
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 1,
                maxTrackedOffsetsPerPartition = 128,
                additionalAssignmentPositions = mapOf(unaffectedPartition to 0L),
                initialChannelRecords = listOf(record(topic = "prefill", offset = 0L)),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(
                            blockedPartition,
                            record(offset = 0L),
                            record(offset = 127L),
                            *Array(8) { index -> record(offset = 128L + index) }
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()
            verify(fixture.consumer, timeout(2_000)).pause(eq(setOf(blockedPartition, unaffectedPartition)))

            assertEquals("prefill", withTimeout(2_000) { fixture.workChannel.receive() }.topic())
            assertEquals(0L, withTimeout(2_000) { fixture.workChannel.receive() }.offset())
            assertEquals(127L, withTimeout(2_000) { fixture.workChannel.receive() }.offset())

            verify(fixture.consumer, timeout(2_000)).resume(eq(setOf(unaffectedPartition)))

            job.cancel()
            job.join()
            verify(fixture.consumer).close()
        }

        @Test
        fun `when partitions assigned in AT_LEAST_ONCE_NO_ORDERING mode then registry is updated and position is queried`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 42L,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()

            verify(fixture.consumer, timeout(2_000)).position(fixture.topicPartition)

            val state = fixture.awaitAssignedState(commitBaselineOffset = 41L)

            assertEquals(fixture.topicPartition, state.topicPartition)
            assertEquals(41L, state.trackerRefForTest().lastProcessedOffset)
            assertNull(state.lastCommittedOffset)
            assertEquals(listOf(state), metrics.boundPartitionStats.toList())
            assertFalse(metrics.polls.isEmpty())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when partitions assigned with offset metadata then tracker is restored from committed metadata`() = runBlocking {
            val restoredTracker = OffsetTracker(initialProcessedOffset = 41L)
            restoredTracker.markProcessed(43L)
            val metadata = OffsetTrackerMetadata.encode(
                restoredTracker.snapshot(),
                OffsetTrackerMetadataContext("test-group", TopicPartition("topic-a", 0), 42L)
            ).metadata!!
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                committedOffsets = mapOf(TopicPartition("topic-a", 0) to OffsetAndMetadata(42L, metadata)),
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()

            val state = fixture.awaitAssignedState(commitBaselineOffset = 41L)

            assertEquals(41L, state.trackerRefForTest().lastProcessedOffset)
            assertEquals(41L, state.lastCommittedOffset)
            assertFalse(state.isProcessed(42L))
            assertTrue(state.isProcessed(43L))
            verify(fixture.consumer, never()).position(fixture.topicPartition)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when restored metadata exceeds current tracker limit then committed offset is used`() = runBlocking {
            val restoredTracker = OffsetTracker(
                initialProcessedOffset = 41L,
                initialCapacity = 256,
                maxCapacityBits = 256
            )
            restoredTracker.markProcessed(43L)
            val metadata = OffsetTrackerMetadata.encode(
                restoredTracker.snapshot(),
                OffsetTrackerMetadataContext("test-group", TopicPartition("topic-a", 0), 42L)
            ).metadata!!
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                maxTrackedOffsetsPerPartition = 128,
                committedOffsets = mapOf(TopicPartition("topic-a", 0) to OffsetAndMetadata(42L, metadata)),
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()

            val state = fixture.awaitAssignedState(commitBaselineOffset = 41L)
            assertEquals(128, state.offsetTrackerBitCapacity)
            assertFalse(state.isProcessed(43L))
            assertEquals(41L, state.trackerRefForTest().lastProcessedOffset)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when restored ring contradicts committed frontier then fallback accepts committed offset`() = runBlocking {
            val metadataContext = OffsetTrackerMetadataContext(
                "test-group",
                TopicPartition("topic-a", 0),
                128L
            )
            val metadata = OffsetTrackerMetadata.encode(
                OffsetTrackerSnapshot(
                    headWordOffset = 0L,
                    headWordIndex = 0,
                    words = longArrayOf(0L, 0L)
                ),
                metadataContext
            ).metadata!!
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                maxTrackedOffsetsPerPartition = 128,
                committedOffsets = mapOf(
                    TopicPartition("topic-a", 0) to OffsetAndMetadata(128L, metadata)
                ),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 128L))
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            val delivered = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals(128L, delivered.offset())
            val state = fixture.awaitAssignedState(commitBaselineOffset = 127L)
            assertEquals(128, state.offsetTrackerBitCapacity)
            assertFalse(state.isProcessed(128L))

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when kafka omits offsets then only the missing range is marked processed`() = runBlocking {
            val pollCount = AtomicInteger()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                committedOffsets = mapOf(TopicPartition("topic-a", 0) to OffsetAndMetadata(42L)),
                pollAnswer = {
                    when (pollCount.getAndIncrement()) {
                        0 -> recordsOf(topicPartition, record(offset = 42L))
                        1 -> recordsOf(topicPartition, record(offset = 45L))
                        else -> emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            val first = withTimeout(2_000) { fixture.workChannel.receive() }
            val second = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals(42L, first.offset())
            assertEquals(45L, second.offset())

            val state = fixture.awaitAssignedState(commitBaselineOffset = 41L)
            state.advanceAndGetPendingOffsetsCount()
            assertEquals(41L, state.trackerRefForTest().lastProcessedOffset)
            assertFalse(state.isProcessed(42L))
            assertTrue(state.isProcessed(43L))
            assertTrue(state.isProcessed(44L))
            assertFalse(state.isProcessed(45L))

            state.markProcessed(42L)
            state.advanceAndGetPendingOffsetsCount()
            assertEquals(44L, state.trackerRefForTest().lastProcessedOffset)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when polled record is already processed from metadata then it is not sent to work channel`() = runBlocking {
            val restoredTracker = OffsetTracker(initialProcessedOffset = 41L)
            restoredTracker.markProcessed(43L)
            val metadata = OffsetTrackerMetadata.encode(
                restoredTracker.snapshot(),
                OffsetTrackerMetadataContext("test-group", TopicPartition("topic-a", 0), 42L)
            ).metadata!!
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                committedOffsets = mapOf(TopicPartition("topic-a", 0) to OffsetAndMetadata(42L, metadata)),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(
                            topicPartition,
                            record(offset = 42L),
                            record(offset = 43L)
                        )
                    } else {
                        emptyRecords()
                    }
                }
            )

            val job = fixture.start()

            val delivered = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals(42L, delivered.offset())
            delay(100)
            assertTrue(fixture.workChannel.tryReceive().isFailure)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when prepare for shutdown called then wakeup is invoked`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 16,
                pollAnswer = {
                    Thread.sleep(50)
                    emptyRecords()
                }
            )

            val job = fixture.start()

            verify(fixture.consumer, timeout(2_000))
                .subscribe(eq(listOf("topic-a")), any<ConsumerRebalanceListener>())

            fixture.loop.prepareForShutdown()

            verify(fixture.consumer, timeout(2_000)).wakeup()

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when partition is revoked in AT_LEAST_ONCE_NO_ORDERING mode then ready offsets are committed`() = runBlocking {
            val listenerRef = AtomicReference<ConsumerRebalanceListener?>()
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 101L,
                listenerRef = listenerRef,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()

            val state = fixture.awaitAssignedState(commitBaselineOffset = 100L)
            state.trackerRefForTest().markProcessed(101L)
            listenerRef.get()!!.onPartitionsRevoked(listOf(fixture.topicPartition))

            fixture.awaitDeadlineBoundedCommit(101L)
            awaitFor(2_000L, 10L) { metrics.commits.firstOrNull() }
            assertEquals(true, metrics.commits.single().success)
            assertEquals(1L, metrics.commits.single().offsetsCount)
            awaitFor(2_000L, 10L) { metrics.unboundPartitionMetrics.firstOrNull() }
            assertEquals(listOf(PartitionMetricsKey("topic-a", 0)), metrics.unboundPartitionMetrics.toList())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when partition is revoked with an open gap then only the final snapshot is committed`() = runBlocking {
            val listenerRef = AtomicReference<ConsumerRebalanceListener?>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 101L,
                commitIntervalMs = 60_000L,
                listenerRef = listenerRef,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()
            val state = fixture.awaitAssignedState(commitBaselineOffset = 100L)
            state.markProcessed(102L)
            state.markProcessed(103L)

            listenerRef.get()!!.onPartitionsRevoked(listOf(fixture.topicPartition))
            fixture.awaitDeadlineBoundedCommit(100L)
            state.markProcessed(101L)
            delay(100)

            verify(fixture.consumer, never())
                .commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when commit interval elapses then completions below threshold are saved behind a gap`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 201L,
                commitIntervalMs = 25L,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()

            val state = fixture.awaitAssignedState(commitBaselineOffset = 200L)
            state.markProcessed(202L)

            fixture.awaitCommit(200L)
            awaitFor(2_000L, 10L) { metrics.commits.firstOrNull() }
            assertEquals(0L, metrics.commits.single().offsetsCount)
            val metadataStats = metrics.offsetCommitMetadata.single()
            assertEquals("topic-a", metadataStats.topic)
            assertEquals(true, metadataStats.includedInCommit)
            assertTrue(metadataStats.candidateSizeBytes > 0)
            assertEquals(1.0, metadataStats.compressionRatio)

            state.markProcessed(201L)
            fixture.awaitCommit(202L)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `oversized metadata preserves a snapshot at the same offset and allows offset advancement`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 1,
                pollAnswer = { emptyRecords() }
            )
            val job = fixture.start()
            try {
                val state = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                state.markProcessed(102L)
                fixture.awaitCommit(99L)

                markOversizedTail(state, fromOffset = 103L)

                val stats = awaitFor(2_000L, 10L) {
                    metrics.offsetCommitMetadata.firstOrNull { !it.includedInCommit }
                }
                assertFalse(stats.includedInCommit)
                assertTrue(stats.limitUtilization > 1.0)
                state.markProcessed(100L)
                fixture.awaitCommitAttempts(2)
                verify(fixture.consumer, times(1)).commitSync(
                    argThat<Map<TopicPartition, OffsetAndMetadata>> { get(fixture.topicPartition)?.offset() == 100L }
                )
                verify(fixture.consumer).commitSync(
                    argThat<Map<TopicPartition, OffsetAndMetadata>> {
                        get(fixture.topicPartition)?.let { it.offset() == 101L && it.metadata().isEmpty() } == true
                    }
                )
            } finally {
                job.cancel()
                job.join()
            }
        }

        @Test
        fun `oversized snapshot preserves broker metadata after a commit response times out`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val brokerCommit = AtomicReference<OffsetAndMetadata?>()
            val firstCommit = AtomicBoolean(true)
            val firstLookupAfterCommit = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                commitIntervalMs = 250L,
                commitRecordsThreshold = 1,
                pollAnswer = { emptyRecords() }
            )
            whenever(fixture.consumer.committed(any<Set<TopicPartition>>())).thenAnswer {
                val saved = brokerCommit.get()
                if (saved == null) {
                    emptyMap<TopicPartition, OffsetAndMetadata>()
                } else {
                    if (firstLookupAfterCommit.compareAndSet(true, false)) {
                        throw TimeoutException("could not read the broker offset")
                    }
                    mapOf(fixture.topicPartition to saved)
                }
            }
            doAnswer { invocation ->
                val request = invocation.getArgument<Map<TopicPartition, OffsetAndMetadata>>(0)
                brokerCommit.set(request.getValue(fixture.topicPartition))
                if (firstCommit.compareAndSet(true, false)) {
                    val state = checkNotNull(fixture.registry.partitionStateFor(fixture.topicPartition))
                    assertNull(state.lastCommittedOffset)
                    markOversizedTail(state, fromOffset = 102L)
                    throw TimeoutException("commit response was lost")
                }
                null
            }.whenever(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            try {
                val state = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                state.markProcessed(101L)
                awaitFor(2_000L, 10L) { metrics.commits.firstOrNull { !it.success } }
                val saved = checkNotNull(brokerCommit.get())
                assertEquals(100L, saved.offset())
                assertTrue(saved.metadata().isNotEmpty())

                awaitFor(2_000L, 10L) { state.lastCommittedOffset?.takeIf { it == 99L } }

                assertFalse(state.isProcessed(100L))
                assertEquals(saved, brokerCommit.get())
                verify(fixture.consumer, times(3)).committed(setOf(fixture.topicPartition))
                verify(fixture.consumer, times(1)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
                assertEquals(listOf(true, false, false), metrics.offsetCommitMetadata.map { it.includedInCommit })
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `a failed offset lookup still commits ready snapshots from other partitions`() = runBlocking {
            val secondPartition = TopicPartition("topic-a", 1)
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                additionalAssignmentPositions = mapOf(secondPartition to 500L),
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 10,
                pollAnswer = { emptyRecords() }
            )
            whenever(fixture.consumer.committed(setOf(fixture.topicPartition)))
                .thenThrow(TimeoutException("could not read the broker offset"))

            val job = fixture.start()
            try {
                val first = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                val second = awaitFor(2_000L, 10L) {
                    fixture.registry.partitionStateFor(secondPartition)?.takeIf { it.commitBaselineOffset == 499L }
                }
                second.markProcessed(500L)
                markOversizedTail(first, fromOffset = 101L)

                awaitFor(2_000L, 10L) { metrics.commits.firstOrNull { it.success } }
                verify(fixture.consumer).committed(setOf(fixture.topicPartition))
                verify(fixture.consumer).commitSync(argThat<Map<TopicPartition, OffsetAndMetadata>> {
                    keys == setOf(secondPartition) &&
                        getValue(secondPartition).let { it.offset() == 501L && it.metadata().isNotEmpty() }
                })
                assertNull(first.lastCommittedOffset)
                assertEquals(500L, second.lastCommittedOffset)
                assertEquals(1, metrics.commits.single().partitionsCount)
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `revocation commits other snapshots before retrying an unreadable offset and reports failure`() = runBlocking {
            val secondPartition = TopicPartition("topic-a", 1)
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val revoke = AtomicBoolean(false)
            val revokeResult = CompletableDeferred<Result<Unit>>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                additionalAssignmentPositions = mapOf(secondPartition to 500L),
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = Int.MAX_VALUE,
                listenerRef = listener,
                pollAnswer = {
                    if (revoke.compareAndSet(true, false)) {
                        revokeResult.complete(runCatching {
                            checkNotNull(listener.get()).onPartitionsRevoked(listOf(topicPartition, secondPartition))
                        })
                    }
                    emptyRecords()
                }
            )
            whenever(fixture.consumer.committed(eq(setOf(fixture.topicPartition)), any<Duration>()))
                .thenThrow(TimeoutException("could not read the broker offset"))

            val job = fixture.start()
            try {
                val first = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                val second = awaitFor(2_000L, 10L) {
                    fixture.registry.partitionStateFor(secondPartition)?.takeIf { it.commitBaselineOffset == 499L }
                }
                second.markProcessed(500L)
                markOversizedTail(first, fromOffset = 101L)

                revoke.set(true)
                val result = withTimeout(2_000L) { revokeResult.await() }
                val failure = assertThrows(RuntimeException::class.java) { result.getOrThrow() }
                assertTrue(failure.message.orEmpty().startsWith("Final commit failed for revoked partitions"))
                val calls = inOrder(fixture.consumer)
                calls.verify(fixture.consumer).committed(eq(setOf(fixture.topicPartition)), any<Duration>())
                calls.verify(fixture.consumer).commitSync(
                    argThat<Map<TopicPartition, OffsetAndMetadata>> {
                        keys == setOf(secondPartition) &&
                            getValue(secondPartition).let { it.offset() == 501L && it.metadata().isNotEmpty() }
                    },
                    any<Duration>()
                )
                calls.verify(fixture.consumer).committed(eq(setOf(fixture.topicPartition)), any<Duration>())
                verify(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>(), any<Duration>())
                assertNull(first.lastCommittedOffset)
                assertEquals(500L, second.lastCommittedOffset)
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `oversized first snapshot retries the initial position without metadata after commit failure`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                commitIntervalMs = 250L,
                commitRecordsThreshold = 1,
                pollAnswer = { emptyRecords() }
            )
            doThrow(IllegalStateException("commit failed"))
                .doAnswer {
                    assertNull(fixture.registry.partitionStateFor(fixture.topicPartition)!!.lastCommittedOffset)
                    null
                }
                .whenever(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            try {
                val state = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                assertNull(state.lastCommittedOffset)
                markOversizedTail(state, fromOffset = 101L)

                awaitFor(2_000L, 10L) { metrics.commits.firstOrNull { it.success } }
                assertEquals(99L, state.lastCommittedOffset)
                assertFalse(state.isProcessed(100L))
                assertEquals(listOf(false, true), metrics.commits.map { it.success })
                assertEquals(listOf(0L, 0L), metrics.commits.map { it.offsetsCount })
                delay(300L)
                verify(fixture.consumer, times(2)).commitSync(
                    eq(mapOf(fixture.topicPartition to OffsetAndMetadata(100L)))
                )
                verify(fixture.consumer, times(2)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        @Test
        fun `revocation retries saving the initial position when the first snapshot is oversized`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val revoke = AtomicBoolean(false)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                metrics = metrics,
                workChannelCapacity = 4,
                assignmentPosition = 100L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = Int.MAX_VALUE,
                listenerRef = listener,
                pollAnswer = {
                    if (revoke.compareAndSet(true, false)) {
                        listener.get()!!.onPartitionsRevoked(listOf(topicPartition))
                    }
                    emptyRecords()
                }
            )
            doThrow(IllegalStateException("commit failed"))
                .doNothing()
                .whenever(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>(), any<Duration>())
            val job = fixture.start()
            try {
                val state = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                assertNull(state.lastCommittedOffset)
                markOversizedTail(state, fromOffset = 101L)
                revoke.set(true)

                verify(fixture.consumer, timeout(2_000).times(2)).commitSync(
                    eq(mapOf(fixture.topicPartition to OffsetAndMetadata(100L))),
                    any<Duration>()
                )
                verify(fixture.consumer, never()).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
                assertEquals(listOf(false), metrics.offsetCommitMetadata.map { it.includedInCommit })
            } finally {
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }
        }

        private fun markOversizedTail(state: PartitionState, fromOffset: Long) {
            val random = kotlin.random.Random(62)
            synchronized(state.trackerRefForTest()) {
                for (offset in fromOffset until fromOffset + 65_536) {
                    if (random.nextBoolean()) state.markProcessed(offset)
                }
            }
        }

        @Test
        fun `when record threshold is reached then offsets are committed before interval`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 201L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 3,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()
            val state = fixture.awaitAssignedState(commitBaselineOffset = 200L)

            state.markProcessed(201L)
            state.markProcessed(202L)
            state.markProcessed(203L)

            fixture.awaitCommit(203L)

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `record threshold sums first completions across partitions even behind a gap`() = runBlocking {
            val secondPartition = TopicPartition("topic-a", 1)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 201L,
                additionalAssignmentPositions = mapOf(secondPartition to 501L),
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 3,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()
            val firstState = fixture.awaitAssignedState(commitBaselineOffset = 200L)
            val secondState = awaitFor(2_000L, 10L) {
                fixture.registry.partitionStateFor(secondPartition)
            }

            firstState.markProcessed(202L)
            firstState.markProcessed(202L)
            secondState.markProcessed(501L)
            delay(100L)
            verify(fixture.consumer, never()).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())
            secondState.markProcessed(502L)

            verify(fixture.consumer, timeout(2_000)).commitSync(
                argThat<Map<TopicPartition, OffsetAndMetadata>> {
                    get(fixture.topicPartition)?.offset() == 201L &&
                            get(secondPartition)?.offset() == 503L
                }
            )

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when snapshot commit behind a gap fails then the timer retries it once`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 300L,
                commitIntervalMs = 250L,
                commitRecordsThreshold = 1,
                pollAnswer = { emptyRecords() }
            )

            doThrow(IllegalStateException("commit failed"))
                .doNothing()
                .whenever(fixture.consumer)
                .commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            val state = fixture.awaitAssignedState(commitBaselineOffset = 299L)

            state.markProcessed(301L)
            fixture.awaitCommitAttempts(1)
            delay(100L)
            verify(fixture.consumer, times(1)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            fixture.awaitCommitAttempts(2)

            verify(fixture.consumer, timeout(2_000).times(2)).commitSync(
                argThat<Map<TopicPartition, OffsetAndMetadata>> {
                    get(fixture.topicPartition)?.let { it.offset() == 300L && it.metadata().isNotEmpty() } == true
                }
            )
            delay(350L)
            verify(fixture.consumer, times(2)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `restart skips only records in the last successful snapshot behind a gap`() = runBlocking {
            val commits = ConcurrentLinkedQueue<OffsetAndMetadata>()
            val commitStarted = CountDownLatch(1)
            val finishCommit = CountDownLatch(1)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 8,
                assignmentPosition = 100L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 2,
                pollAnswer = { emptyRecords() }
            )
            doAnswer { invocation ->
                if (commits.isEmpty()) {
                    commitStarted.countDown()
                    check(finishCommit.await(5, TimeUnit.SECONDS))
                }
                commits += invocation.getArgument<Map<TopicPartition, OffsetAndMetadata>>(0)
                    .getValue(fixture.topicPartition)
                null
            }.whenever(fixture.consumer).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            val savedCommit = try {
                val state = fixture.awaitAssignedState(commitBaselineOffset = 99L)
                state.markProcessed(101L)
                state.markProcessed(102L)
                assertTrue(commitStarted.await(2, TimeUnit.SECONDS))
                state.markProcessed(103L)
                state.markProcessed(104L)
                finishCommit.countDown()
                awaitFor(2_000L, 10L) { commits.toList().takeIf { it.size == 2 } }
                    .also { state.markProcessed(105L) }
            } finally {
                finishCommit.countDown()
                job.cancel()
                job.join()
                fixture.loop.releaseResources()
            }

            val context = OffsetTrackerMetadataContext("test-group", fixture.topicPartition, 100L)
            assertEquals(listOf(100L, 100L), savedCommit.map { it.offset() })
            assertEquals(listOf(2, 4), savedCommit.map { commit ->
                val snapshot = OffsetTrackerMetadata.decode(commit.metadata(), context)
                OffsetTracker(initialProcessedOffset = 99L, snapshot = snapshot).completedAhead
            })

            val firstPoll = AtomicBoolean(true)
            val restarted = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 8,
                commitRecordsThreshold = 2,
                committedOffsets = mapOf(fixture.topicPartition to savedCommit.last()),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, *(100L..105L).map { record(offset = it) }.toTypedArray())
                    } else {
                        emptyRecords()
                    }
                }
            )
            val restartedJob = restarted.start()
            try {
                val replay = withTimeout(2_000) {
                    List(2) { restarted.workChannel.receive().offset() }
                }
                assertEquals(listOf(100L, 105L), replay)
                val restored = restarted.awaitAssignedState(commitBaselineOffset = 99L)
                replay.forEach(restored::markProcessed)
                restarted.awaitCommit(105L)
                assertTrue(restarted.workChannel.tryReceive().isFailure)
            } finally {
                restartedJob.cancel()
                restartedJob.join()
                restarted.loop.releaseResources()
            }
        }

        @Test
        fun `when commits keep failing then retry requires another full record threshold`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 300L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 3,
                pollAnswer = { emptyRecords() }
            )
            doThrow(IllegalStateException("first commit failed"))
                .doThrow(IllegalStateException("second commit failed"))
                .whenever(fixture.consumer)
                .commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            val job = fixture.start()
            val state = fixture.awaitAssignedState(commitBaselineOffset = 299L)

            state.markProcessed(300L)
            state.markProcessed(301L)
            state.markProcessed(302L)
            fixture.awaitCommitAttempts(1)

            state.markProcessed(303L)
            state.markProcessed(304L)
            delay(100L)
            verify(fixture.consumer, times(1)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            state.markProcessed(305L)
            fixture.awaitCommitAttempts(2)

            state.markProcessed(306L)
            delay(100L)
            verify(fixture.consumer, times(2)).commitSync(any<Map<TopicPartition, OffsetAndMetadata>>())

            job.cancel()
            job.join()
        }

        @Test
        fun `when shutdown drains stashed records then ready signal completes without resume`() = runBlocking {
            val firstPoll = AtomicBoolean(true)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 1,
                assignmentPosition = 100L,
                initialChannelRecords = listOf(record(topic = "prefill", offset = 0L)),
                pollAnswer = {
                    if (firstPoll.compareAndSet(true, false)) {
                        recordsOf(topicPartition, record(offset = 123L))
                    } else {
                        emptyRecords()
                    }
                }
            )

            val pauseEvents = AtomicInteger()
            fixture.registry.backpressureObserver = object : ConsumerBackpressureObserver {
                override fun onFirstAssignment() = Unit
                override fun onPaused(pollLoopId: Int, partitions: Set<TopicPartition>) { pauseEvents.incrementAndGet() }
                override fun onResumed(pollLoopId: Int, partitions: Set<TopicPartition>) = Unit
            }
            val job = fixture.start()

            fixture.awaitPause()

            val readyForShutdown = fixture.loop.prepareForShutdown()
            delay(100)
            assertFalse(readyForShutdown.isCompleted)

            val prefilled = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("prefill", prefilled.topic())

            val drained = withTimeout(2_000) { fixture.workChannel.receive() }
            assertEquals("topic-a", drained.topic())
            assertEquals(123L, drained.offset())

            withTimeout(2_000) { readyForShutdown.await() }
            verify(fixture.consumer, timeout(2_000)).wakeup()
            assertEquals(1, pauseEvents.get())

            job.cancel()
            job.join()

            verify(fixture.consumer).close()
        }

        @Test
        fun `when shutdown performs final commit then remaining drain deadline is used`() = runBlocking {
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 10L,
                pollAnswer = { emptyRecords() }
            )
            fixture.loop.configureShutdownDrainTimeout(kotlin.time.Duration.parse("2s"))
            val job = fixture.start()
            fixture.awaitAssignedState(commitBaselineOffset = 9L)

            withTimeout(2_000) { fixture.loop.prepareForShutdown().await() }
            withTimeout(2_000) { fixture.loop.finalizeShutdown().await() }
            job.join()

            verify(fixture.consumer).commitSync(
                any<Map<TopicPartition, OffsetAndMetadata>>(),
                any<Duration>()
            )
        }

        @Test
        fun `when finalization starts after poll then pending wakeup does not interrupt final commit`() = runBlocking {
            val pendingWakeup = AtomicBoolean(false)
            val pollCalls = AtomicInteger(0)
            val initialPollEntered = CountDownLatch(1)
            val releaseInitialPoll = CountDownLatch(1)
            val finalizationWindowEntered = CountDownLatch(1)
            val releaseFinalizationWindow = CountDownLatch(1)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 10L,
                commitIntervalMs = 60_000L,
                commitRecordsThreshold = 1_000,
                pollAnswer = {
                    when (pollCalls.incrementAndGet()) {
                        1 -> {
                            initialPollEntered.countDown()
                            check(releaseInitialPoll.await(2, TimeUnit.SECONDS)) {
                                "Timed out waiting to release the initial poll"
                            }
                        }
                        3 -> {
                            finalizationWindowEntered.countDown()
                            check(releaseFinalizationWindow.await(2, TimeUnit.SECONDS)) {
                                "Timed out waiting to release the finalization window"
                            }
                        }
                    }
                    if (pendingWakeup.compareAndSet(true, false)) {
                        throw org.apache.kafka.common.errors.WakeupException()
                    }
                    emptyRecords()
                }
            )
            doAnswer {
                pendingWakeup.set(true)
                null
            }.whenever(fixture.consumer).wakeup()
            doAnswer {
                if (pendingWakeup.compareAndSet(true, false)) {
                    throw org.apache.kafka.common.errors.WakeupException()
                }
                null
            }.whenever(fixture.consumer).commitSync(
                any<Map<TopicPartition, OffsetAndMetadata>>(),
                any<Duration>()
            )

            val job = fixture.start()
            val state = fixture.awaitAssignedState(commitBaselineOffset = 9L)
            assertTrue(initialPollEntered.await(2, TimeUnit.SECONDS))
            state.markProcessed(10L)

            try {
                val readyForShutdown = fixture.loop.prepareForShutdown()
                releaseInitialPoll.countDown()
                withTimeout(2_000) { readyForShutdown.await() }
                assertTrue(finalizationWindowEntered.await(2, TimeUnit.SECONDS))

                val finalized = fixture.loop.finalizeShutdown()
                releaseFinalizationWindow.countDown()
                withTimeout(2_000) { finalized.await() }
                withTimeout(2_000) { job.join() }
            } finally {
                releaseInitialPoll.countDown()
                releaseFinalizationWindow.countDown()
            }

            assertFalse(job.isCancelled)
            verify(fixture.consumer, times(1)).wakeup()
            verify(fixture.consumer).commitSync(
                argThat<Map<TopicPartition, OffsetAndMetadata>> {
                    get(fixture.topicPartition)?.let { committed ->
                        committed.offset() == 11L && committed.metadata().isNotEmpty()
                    } == true
                },
                any<Duration>()
            )
            verify(fixture.consumer).close()
        }

        @Test
        fun `when recovery initializes assignment then deadline and reason are preserved`() = runBlocking {
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val polls = AtomicInteger(0)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 10L,
                listenerRef = listener,
                pollAnswer = {
                    when (polls.incrementAndGet()) {
                        2 -> listener.get()!!.onPartitionsLost(setOf(topicPartition))
                        3 -> listener.get()!!.onPartitionsAssigned(setOf(topicPartition))
                    }
                    emptyRecords()
                }
            )
            val job = fixture.start()

            awaitFor(2_000L, 10L) {
                fixture.loop.stateSnapshot().takeIf {
                    !it.recovering && it.lastRecoveryReason?.startsWith("partitions lost") == true
                }
            }

            verify(fixture.consumer, timeout(2_000)).committed(
                any<Set<TopicPartition>>(),
                any<Duration>()
            )
            verify(fixture.consumer, timeout(2_000)).position(eq(fixture.topicPartition), any<Duration>())

            job.cancel()
            job.join()
        }

        @Test
        fun `when recovery backoff exceeds deadline then backoff and client close are bounded`() = runBlocking {
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val triggerLoss = AtomicBoolean(false)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 10L,
                listenerRef = listener,
                pollAnswer = {
                    if (triggerLoss.compareAndSet(true, false)) {
                        listener.get()!!.onPartitionsLost(setOf(topicPartition))
                    }
                    emptyRecords()
                }
            )
            fixture.loop.configureRecovery(
                timeout = kotlin.time.Duration.parse("25ms"),
                retryBackoff = kotlin.time.Duration.parse("30s")
            )
            val job = fixture.start()
            fixture.awaitAssignedState(commitBaselineOffset = 9L)

            triggerLoss.set(true)
            withTimeout(2_000) { job.join() }

            assertTrue(job.isCancelled)
            verify(fixture.consumer).close(any<Duration>())
        }

        @Test
        fun `when lost callback timeout is wrapped then failure is terminal and consumer is not recreated`() = runBlocking {
            val listener = AtomicReference<ConsumerRebalanceListener?>()
            val triggerLoss = AtomicBoolean(false)
            val lossTriggered = AtomicBoolean(false)
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.AT_LEAST_ONCE_NO_ORDERING,
                workChannelCapacity = 4,
                assignmentPosition = 10L,
                listenerRef = listener,
                pollAnswer = {
                    if (triggerLoss.get() && lossTriggered.compareAndSet(false, true)) {
                        try {
                            listener.get()!!.onPartitionsLost(setOf(topicPartition))
                        } catch (error: Throwable) {
                            throw KafkaException("rebalance callback failed", error)
                        }
                    }
                    emptyRecords()
                }
            )
            fixture.loop.configureProcessingCancellationTimeout(kotlin.time.Duration.parse("1ms"))
            val job = fixture.start()
            fixture.awaitAssignedState(commitBaselineOffset = 9L)
            val record = record(offset = 10L)
            fixture.registry.observe(record)
            assertTrue(fixture.registry.tryStart(record))

            triggerLoss.set(true)
            withTimeout(2_000) { job.join() }

            assertTrue(job.isCancelled)
            verify(fixture.consumer, times(1)).subscribe(eq(listOf("topic-a")), any<ConsumerRebalanceListener>())
        }

        @Test
        fun `kafka client metrics follow poll loop lifecycle`() = runBlocking {
            val metrics = RecordingMetrics<ByteArray, ByteArray>()
            val fixture = PollLoopFixture(
                processingMode = ProcessingMode.FRESHNESS_FIRST_DROP_OLDEST,
                metrics = metrics,
                workChannelCapacity = 1,
                pollAnswer = { emptyRecords() }
            )

            val job = fixture.start()
            awaitFor(2_000L, 10L) {
                metrics.boundKafkaConsumers.singleOrNull()
            }

            job.cancel()
            job.join()

            assertEquals(listOf(1 to fixture.consumer), metrics.boundKafkaConsumers)
            assertEquals(listOf(1), metrics.unboundKafkaConsumers)
            verify(fixture.consumer).close()
        }
    }
}

private fun record(
    topic: String = "topic-a",
    partition: Int = 0,
    offset: Long,
    key: String = "key",
    value: String = "value"
) = ConsumerRecord(
    topic,
    partition,
    offset,
    key.toByteArray(),
    value.toByteArray()
)

private fun ConsumerRecord<ByteArray, ByteArray>.withRecordSet(
    value: String
): ConsumerRecord<ByteArray, ByteArray> = apply {
    headers().add("record-set", value.toByteArray(Charsets.UTF_8))
}

private fun sameRecordSet(value: String): RecordAdmission<ByteArray, ByteArray> =
    RecordAdmission { record ->
        record.headers().lastHeader("record-set")?.value()?.toString(Charsets.UTF_8) != value
    }
