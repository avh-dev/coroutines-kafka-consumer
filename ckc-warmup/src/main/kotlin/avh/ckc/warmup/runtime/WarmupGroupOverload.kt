package avh.ckc.warmup.runtime

import avh.ckc.warmup.kafka.WarmupControlChannel
import avh.ckc.warmup.kafka.kafkaClusterId
import avh.ckc.warmup.protocol.MainConsumerGroup
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.SessionEnded
import avh.ckc.warmup.protocol.WarmupControlNamespace
import avh.ckc.warmup.protocol.WarmupInstanceId
import avh.ckc.warmup.protocol.WarmupParticipantId
import avh.ckc.warmup.protocol.WarmupSessionEndState
import avh.ckc.warmup.protocol.WarmupSessionId
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.slf4j.LoggerFactory

internal val OVERLOAD_SIGNAL_TTL = 10.seconds
private val overloadRefreshInterval = 2.seconds
private val overloadSampleInterval = 200.milliseconds

/** Local, monotonic measurement independent of metrics scraping and poll-loop pause calls. */
internal class SustainedQueuePressure(private val threshold: Double, private val sustain: Duration) {
    private var aboveThresholdSince: TimeSource.Monotonic.ValueTimeMark? = null

    fun sample(fill: Double?, now: TimeSource.Monotonic.ValueTimeMark = TimeSource.Monotonic.markNow()): Boolean {
        if (fill == null || fill < threshold) {
            aboveThresholdSince = null
            return false
        }
        val since = aboveThresholdSince ?: now.also { aboveThresholdSince = it }
        return now - since >= sustain
    }
}

/** Tracks independent reports, so recovery by one consumer cannot clear another consumer's signal. */
internal class WarmupGroupOverloadReports {
    private data class Source(
        val group: MainConsumerGroup,
        val instance: WarmupInstanceId,
        val participant: WarmupParticipantId
    )

    private val reports = mutableMapOf<Source, MainGroupOverload>()

    fun update(report: MainGroupOverload, now: Long = System.currentTimeMillis()) {
        expire(now)
        if (report.expiresAtEpochMillis <= now ||
            report.expiresAtEpochMillis - now > 2 * OVERLOAD_SIGNAL_TTL.inWholeMilliseconds
        ) return
        val source = Source(report.group, report.senderInstanceId, report.source)
        val previous = reports[source]
        if (previous == null || report.expiresAtEpochMillis > previous.expiresAtEpochMillis ||
            report.expiresAtEpochMillis == previous.expiresAtEpochMillis && report.queueFillFraction == null
        ) reports[source] = report
    }

    fun active(groups: Collection<MainConsumerGroup>, now: Long = System.currentTimeMillis()): MainGroupOverload? {
        expire(now)
        return reports.values.asSequence().filter { it.queueFillFraction != null && it.group in groups }
            .minByOrNull { it.detectedAtMillis }
    }

    private fun expire(now: Long) {
        reports.values.removeAll { it.expiresAtEpochMillis <= now }
    }
}

internal suspend fun resolveMainConsumerGroups(
    participants: List<RegisteredTrafficWarmupParticipant>,
    timeout: Duration,
    dispatcher: CoroutineDispatcher,
    adminFactory: (Map<String, Any?>) -> Admin
): Map<WarmupParticipantId, MainConsumerGroup> {
    val log = LoggerFactory.getLogger("avh.ckc.warmup.MainConsumerGroup")
    val groups = mutableMapOf<WarmupParticipantId, MainConsumerGroup>()
    val clusterIds = mutableMapOf<Map<String, Any?>, String?>()
    withTimeoutOrNull(timeout) {
        for (participant in participants) {
            val groupId = participant.mainProperties[ConsumerConfig.GROUP_ID_CONFIG]?.toString()
                ?.takeIf(String::isNotBlank) ?: continue
            val connection = participant.mainProperties - ConsumerConfig.GROUP_ID_CONFIG
            val clusterId = if (connection in clusterIds) clusterIds[connection] else {
                try {
                    runInterruptible(dispatcher) { kafkaClusterId(connection, adminFactory) }
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (error: Exception) {
                    log.debug("Cannot resolve main Kafka cluster for overload signaling, group={}", groupId, error)
                    null
                }.also { clusterIds[connection] = it }
            }
            if (clusterId != null) groups[participant.participantId] = MainConsumerGroup(clusterId, groupId)
        }
    }
    if (groups.isEmpty() && participants.any { ConsumerConfig.GROUP_ID_CONFIG in it.mainProperties }) {
        log.debug("Main consumer group overload signaling is waiting for a Kafka cluster ID")
    }
    return groups
}

internal class WarmupGroupOverloadPublisher(
    private val channel: WarmupControlChannel,
    private val namespace: WarmupControlNamespace,
    private val instanceId: WarmupInstanceId,
    private val threshold: Double,
    private val sustain: Duration
) {
    private val log = LoggerFactory.getLogger(javaClass)

    suspend fun monitor(
        participant: RegisteredTrafficWarmupParticipant,
        group: MainConsumerGroup,
        stillRunning: () -> Boolean
    ) {
        val pressure = SustainedQueuePressure(threshold, sustain)
        val reportId = WarmupSessionId.random()
        var detectedAt: Long? = null
        var lastSent: TimeSource.Monotonic.ValueTimeMark? = null
        suspend fun publish(fill: Double?) {
            val firstDetected = detectedAt ?: return
            val message = MainGroupOverload(
                SessionEnded(namespace, reportId, instanceId, WarmupSessionEndState.COMPLETED, null,
                    "main-group-overload", System.currentTimeMillis() + OVERLOAD_SIGNAL_TTL.inWholeMilliseconds),
                group, participant.participantId, firstDetected, fill
            )
            try {
                withTimeoutOrNull(overloadRefreshInterval) { channel.send(message) }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Exception) {
                log.debug("Failed to send overload report for group {}", group.groupId, error)
            }
        }
        suspend fun clear(fill: Double?) = withContext(NonCancellable) {
            recordTransition(participant, group, fill, active = false)
            publish(null)
            detectedAt = null
            lastSent = null
        }
        try {
            while (stillRunning()) {
                val state = participant.mainConsumer.stateSnapshot()
                if (state.stopped || state.failed) break
                val stats = state.processing
                val fill = if (state.assignedPartitionCount > 0 && stats.workQueueCapacity > 0) {
                    (stats.workQueueSize.toDouble() / stats.workQueueCapacity).coerceIn(0.0, 1.0)
                } else null
                if (pressure.sample(fill)) {
                    if (detectedAt == null) {
                        detectedAt = System.currentTimeMillis()
                        recordTransition(participant, group, fill, active = true)
                    }
                    if (lastSent?.elapsedNow()?.let { it < overloadRefreshInterval } != true) {
                        publish(fill)
                        lastSent = TimeSource.Monotonic.markNow()
                    }
                } else if (detectedAt != null) {
                    clear(fill)
                }
                delay(overloadSampleInterval)
            }
        } finally {
            if (detectedAt != null) clear(null)
        }
    }

    private fun recordTransition(
        participant: RegisteredTrafficWarmupParticipant,
        group: MainConsumerGroup,
        fill: Double?,
        active: Boolean
    ) {
        log.info("Main Kafka group overload active={} group={} cluster={} source_instance={} source_consumer={} queue_fill={}",
            active, group.groupId, group.clusterId, instanceId.value, participant.participantId.value, fill)
        participant.recordOverloadSignal(group.groupId, instanceId.value, fill, active)
    }
}
