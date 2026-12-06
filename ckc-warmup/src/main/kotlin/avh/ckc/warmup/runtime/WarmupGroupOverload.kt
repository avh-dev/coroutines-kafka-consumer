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
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.slf4j.LoggerFactory

internal val OVERLOAD_SIGNAL_TTL = 10.seconds
private val overloadRefreshInterval = 2.seconds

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
    private val instanceId: WarmupInstanceId
) {
    private val log = LoggerFactory.getLogger(javaClass)

    suspend fun monitor(
        participant: RegisteredTrafficWarmupParticipant,
        group: MainConsumerGroup,
        detector: BackpressureOverloadDetector,
        stillRunning: () -> Boolean
    ) {
        val reportId = WarmupSessionId.random()
        var reported: BackpressureOverloadDetector.Signal? = null
        var lastSent: TimeSource.Monotonic.ValueTimeMark? = null
        suspend fun publish(signal: BackpressureOverloadDetector.Signal, fill: Double?) {
            val message = MainGroupOverload(
                SessionEnded(namespace, reportId, instanceId, WarmupSessionEndState.COMPLETED, null,
                    "main-group-overload", System.currentTimeMillis() + OVERLOAD_SIGNAL_TTL.inWholeMilliseconds),
                group, participant.participantId, signal.detectedAtMillis, fill
            )
            try {
                withTimeoutOrNull(overloadRefreshInterval) { channel.send(message) }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Exception) {
                log.debug("Failed to send overload report for group {}", group.groupId, error)
            }
        }
        fun queueFill(): Double {
            val stats = participant.mainConsumer.stateSnapshot().processing
            return (stats.workQueueSize.toDouble() / stats.workQueueCapacity.coerceAtLeast(1)).coerceIn(0.0, 1.0)
        }
        suspend fun clear(fill: Double?) = withContext(NonCancellable) {
            val signal = reported ?: return@withContext
            recordTransition(participant, group, signal, fill, active = false)
            publish(signal, null)
            reported = null
            lastSent = null
        }
        try {
            while (stillRunning()) {
                val state = detector.state()
                val signal = state.signal
                if (signal == null) {
                    if (reported != null) clear(queueFill())
                    withTimeoutOrNull(state.nextCheck) { detector.awaitChange() }
                    continue
                }
                if (signal !== reported) {
                    val fill = queueFill()
                    reported = signal
                    recordTransition(participant, group, signal, fill, active = true)
                    publish(signal, fill)
                    lastSent = TimeSource.Monotonic.markNow()
                    continue
                }
                val refreshIn = lastSent?.let { overloadRefreshInterval - it.elapsedNow() } ?: Duration.INFINITE
                if (refreshIn <= Duration.ZERO) {
                    publish(signal, queueFill())
                    lastSent = TimeSource.Monotonic.markNow()
                    continue
                }
                withTimeoutOrNull(minOf(state.nextCheck, refreshIn)) { detector.awaitChange() }
            }
        } finally {
            clear(null)
        }
    }

    private fun recordTransition(
        participant: RegisteredTrafficWarmupParticipant,
        group: MainConsumerGroup,
        signal: BackpressureOverloadDetector.Signal,
        fill: Double?,
        active: Boolean
    ) {
        log.info("Main Kafka group overload active={} group={} cluster={} source_instance={} source_consumer={} " +
            "first_pause_epoch_ms={} detected_epoch_ms={} queue_fill={}",
            active, group.groupId, group.clusterId, instanceId.value, participant.participantId.value,
            signal.firstPauseAtMillis, signal.detectedAtMillis, fill)
        participant.recordOverloadSignal(group.groupId, instanceId.value, fill, active)
    }
}
