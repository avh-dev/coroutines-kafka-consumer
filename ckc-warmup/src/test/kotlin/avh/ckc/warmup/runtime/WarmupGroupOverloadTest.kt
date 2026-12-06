package avh.ckc.warmup.runtime

import avh.ckc.core.ConsumerStateSnapshot
import avh.ckc.core.CoroutinesKafkaConsumer
import avh.ckc.core.ProcessingRuntimeStateSnapshot
import avh.ckc.warmup.kafka.WarmupControlChannel
import avh.ckc.warmup.protocol.MainConsumerGroup
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.SessionEnded
import avh.ckc.warmup.protocol.WarmupControlCodec
import avh.ckc.warmup.protocol.WarmupControlNamespace
import avh.ckc.warmup.protocol.WarmupInstanceId
import avh.ckc.warmup.protocol.WarmupParticipantId
import avh.ckc.warmup.protocol.WarmupSessionEndState
import avh.ckc.warmup.protocol.WarmupSessionId
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TestTimeSource
import kotlinx.coroutines.test.runTest
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.TopicPartition
import org.mockito.kotlin.any
import org.mockito.kotlin.doSuspendableAnswer
import org.mockito.kotlin.mock
import org.mockito.kotlin.whenever

class WarmupGroupOverloadTest {
    private val group = MainConsumerGroup("cluster", "group")

    @Test
    fun `publisher skips a resumed pause when lookup finishes after the hold expires`() = runTest {
        assertEquals(emptyList(), reportsAfterLookup(7.seconds))
    }

    @Test
    fun `publisher signals a resumed pause when lookup finishes during the hold`() = runTest {
        val reports = reportsAfterLookup(3.seconds)
        assertEquals(listOf(0.0, null), reports.map { it.queueFillFraction })
        val receiver = WarmupGroupOverloadReports()
        receiver.update(reports.first())
        assertEquals(reports.first(), receiver.active(setOf(group)))
    }

    private suspend fun reportsAfterLookup(lookupTime: Duration): List<MainGroupOverload> {
        val time = TestTimeSource()
        val detector = BackpressureOverloadDetector(15.seconds, 5.seconds, time)
        val partition = setOf(TopicPartition("orders", 0))
        detector.onFirstAssignment()
        time += 20.seconds
        detector.onPaused(0, partition)
        detector.onResumed(0, partition)
        time += lookupTime

        val snapshot = mock<ConsumerStateSnapshot>()
        whenever(snapshot.processing).thenReturn(ProcessingRuntimeStateSnapshot(1, 0, 0, 4, 4, 0, 0))
        val consumer = mock<CoroutinesKafkaConsumer<String, String>>()
        whenever(consumer.stateSnapshot()).thenReturn(snapshot)
        val participant = mock<RegisteredTrafficWarmupParticipant>()
        whenever(participant.participantId).thenReturn(WarmupParticipantId("orders"))
        whenever(participant.mainConsumer).thenReturn(consumer)
        val reports = mutableListOf<MainGroupOverload>()
        val channel = mock<WarmupControlChannel>()
        whenever(channel.send(any())).doSuspendableAnswer {
            reports += it.getArgument<MainGroupOverload>(0)
            mock<RecordMetadata>()
        }
        val publisher = WarmupGroupOverloadPublisher(channel, WarmupControlNamespace("namespace"), WarmupInstanceId("source"))
        var firstCheck = true
        publisher.monitor(participant, group, detector) {
            firstCheck.also { firstCheck = false }
        }
        return reports
    }

    @Test
    fun `short initial pauses are ignored and a surviving pause qualifies at the startup deadline`() {
        val time = TestTimeSource()
        val started = time.markNow()
        val detector = BackpressureOverloadDetector(15.seconds, 5.seconds, time) {
            1_000 + started.elapsedNow().inWholeMilliseconds
        }
        val partition = setOf(TopicPartition("orders", 0))
        detector.onFirstAssignment()
        time += 1.seconds
        detector.onPaused(0, partition)
        time += 10.seconds
        detector.onResumed(0, partition)
        assertNull(detector.state().signal)
        detector.onPaused(0, partition)
        assertEquals(4.seconds, detector.state().nextCheck)
        time += 4.seconds
        val state = detector.state()
        assertEquals(BackpressureOverloadDetector.Signal(12_000, 16_000), state.signal)
        time += 2.seconds
        detector.onResumed(0, partition)
        assertNull(detector.state().signal)
    }

    @Test
    fun `reassignments do not reset startup and new pauses extend the hold independently of resume`() {
        val time = TestTimeSource()
        val detector = BackpressureOverloadDetector(15.seconds, 5.seconds, time)
        val first = setOf(TopicPartition("orders", 0))
        val second = setOf(TopicPartition("orders", 1))
        detector.onFirstAssignment()
        time += 20.seconds
        detector.onFirstAssignment()
        detector.onPaused(0, first)
        assertNotNull(detector.state().signal)
        time += 4.seconds
        detector.onPaused(1, second)
        detector.onResumed(0, first)
        time += 6.seconds
        assertNotNull(detector.state().signal)
        detector.onResumed(1, second)
        assertNull(detector.state().signal)

        detector.onPaused(1, first)
        assertNotNull(detector.state().signal)
        time += 4.seconds
        detector.onPaused(1, first)
        detector.onResumed(1, first)
        time += 1.seconds
        assertNotNull(detector.state().signal)
        time += 4.seconds
        assertNull(detector.state().signal)
    }

    @Test
    fun `duplicate reports and renewal preserve independent group and source expiry`() {
        val reports = WarmupGroupOverloadReports()
        val first = report("one")
        val second = report("two")
        reports.update(first, now = 1000)
        reports.update(first, now = 1001)
        reports.update(second, now = 1001)
        assertEquals(first, reports.active(listOf(group), now = 1002))
        assertNull(reports.active(listOf(group.copy(clusterId = "other")), now = 1002))
        assertNull(reports.active(listOf(group.copy(groupId = "other")), now = 1002))
        reports.update(first.copy(queueFillFraction = null), now = 1100)
        reports.update(first, now = 1101)
        assertEquals(second, reports.active(listOf(group), now = 1100))
        val renewed = second.copy(envelope = second.envelope.copy(expiresAtEpochMillis = 13_000))
        reports.update(renewed, now = 3000)
        assertEquals(renewed, reports.active(listOf(group), now = 11_000))
        assertNull(reports.active(listOf(group), now = 13_000))
        reports.update(second, now = 13_000)
        assertNull(reports.active(listOf(group), now = 13_000))
    }

    @Test
    fun `overload reports round trip and remain compatible with peers without overload support`() {
        val active = report("one")
        for (report in listOf(active, active.copy(queueFillFraction = null))) {
            val record = WarmupControlCodec.producerRecord("control", report)
            assertEquals(report.envelope, WarmupControlCodec.decode(record.value()))
            assertEquals(report, WarmupControlCodec.decode(record.value(), record.headers()))
        }
    }

    private fun report(sender: String): MainGroupOverload = MainGroupOverload(
        SessionEnded(WarmupControlNamespace("namespace"), WarmupSessionId.random(), WarmupInstanceId(sender),
            WarmupSessionEndState.COMPLETED, null, "main-group-overload", 11_000),
        group, WarmupParticipantId("source"), 1000, 0.82
    )
}
