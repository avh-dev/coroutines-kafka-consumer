package avh.ckc.warmup.runtime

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
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

class WarmupGroupOverloadTest {
    private val group = MainConsumerGroup("cluster", "group")

    @Test
    fun `short spikes and lost assignment reset the sustained pressure interval`() {
        val detector = SustainedQueuePressure(0.8, 5.seconds)
        val start = TimeSource.Monotonic.markNow()
        assertFalse(detector.sample(1.0, start))
        assertFalse(detector.sample(0.79, start + 4999.milliseconds))
        assertFalse(detector.sample(0.8, start + 5.seconds))
        assertFalse(detector.sample(0.8, start + 9999.milliseconds))
        assertTrue(detector.sample(0.8, start + 10.seconds))
        assertFalse(detector.sample(null, start + 11.seconds))
        assertFalse(detector.sample(0.9, start + 12.seconds))
        assertTrue(detector.sample(0.9, start + 17.seconds))
        assertFalse(detector.sample(0.7, start + 18.seconds))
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
