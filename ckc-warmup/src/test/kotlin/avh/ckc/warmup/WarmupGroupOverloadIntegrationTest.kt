package avh.ckc.warmup

import avh.ckc.core.ProcessingMode
import avh.ckc.core.consumerContainer
import avh.ckc.core.coroutinesKafkaConsumer
import avh.ckc.core.metrics.BackpressureAction
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.WarmupLivenessProbe
import avh.ckc.warmup.protocol.WarmupSessionId
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.producer.RecordMetadata
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.junit.jupiter.Testcontainers
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

@Tag("integration")
@Testcontainers(disabledWithoutDocker = true)
internal class WarmupGroupOverloadIntegrationTest : WarmupContextKafkaFixture() {
    @Test
    fun `main consumer starts publishing overload after its Kafka cluster lookup recovers`() = runBlocking {
        val namespace = unique("overload-recovery")
        val control = unique("control")
        val group = Group(unique("source"), unique("warmup"), unique("group"), "records")
        createTopics(control, group.source, group.destination)
        val kafkaMetadataAvailable = AtomicBoolean(false)
        val mainReady = CompletableDeferred<Unit>()
        val retryFailed = CompletableDeferred<Unit>()
        val gate = CompletableDeferred<Unit>()
        val reportSent = CompletableDeferred<MainGroupOverload>()
        val context = faultInjectionContext(namespace, control, configure = {
            overloadStartupGrace = Duration.ZERO
            onLifecycleEvent { if (it.phase == TrafficWarmupLifecyclePhase.MAIN_READY) mainReady.complete(Unit) }
        }, subscriptionAdminFactory = { properties ->
            if (!kafkaMetadataAvailable.get()) {
                if (mainReady.isCompleted) retryFailed.complete(Unit)
                throw org.apache.kafka.common.errors.TimeoutException("temporarily unavailable")
            }
            Admin.create(properties)
        }, send = { message ->
            send(message).also {
                if (message is MainGroupOverload && message.queueFillFraction != null) reportSent.complete(message)
            }
        })
        val running = consumer(context, group) { gate.await() }
        try {
            running.start()
            withTimeout(15.seconds) {
                running.awaitReady()
                retryFailed.await()
            }
            produceInOrder(group.source, 24)
            kafkaMetadataAvailable.set(true)
            val report = withTimeout(10.seconds) { reportSent.await() }
            assertEquals(group.id, report.group.groupId)
            assertEquals(group.participant, report.source.value)
            assertTrue(checkNotNull(report.queueFillFraction) >= 0.8)
        } finally {
            gate.complete(Unit)
            running.stop()
        }
    }

    @Test
    fun `a warming recipient acts on a replayed overload when its main cluster lookup recovers`() = runBlocking {
        val namespace = unique("overload-recipient-recovery")
        val control = unique("control")
        val group = Group(unique("source"), unique("warmup"), unique("group"), "records")
        createTopicsWithPartitions(mapOf(control to 1, group.source to 2, group.destination to 1))
        val kafkaMetadataAvailable = AtomicBoolean(false)
        val sourceGate = CompletableDeferred<Unit>()
        val reportSent = CompletableDeferred<RecordMetadata>()
        val warming = CompletableDeferred<Unit>()
        val decision = CompletableDeferred<TrafficWarmupOverloadEvent>()
        val donorContext = faultInjectionContext(namespace, control, configure = {
            overloadStartupGrace = Duration.ZERO
        }, send = { message ->
            if (message is MainGroupOverload && message.queueFillFraction != null) {
                // Leave just one active report in Kafka so the recipient must retain it across lookup.
                if (reportSent.isCompleted) reportSent.await()
                else send(message).also { reportSent.complete(it) }
            } else send(message)
        })
        val recipientContext = faultInjectionContext(namespace, control, configure = {
            warmupDuration = 30.seconds
            onLifecycleEvent { event ->
                if (event.phase == TrafficWarmupLifecyclePhase.WARMING) warming.complete(Unit)
                if (event.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION) {
                    decision.complete(checkNotNull(event.overload))
                }
            }
        }, subscriptionAdminFactory = { properties ->
            if (!kafkaMetadataAvailable.get()) {
                throw org.apache.kafka.common.errors.TimeoutException("temporarily unavailable")
            }
            Admin.create(properties)
        })
        val donor = consumer(donorContext, group) { sourceGate.await() }
        val recipient = consumer(recipientContext, group)
        try {
            donor.start()
            withTimeout(15.seconds) { donor.awaitReady() }
            produceInOrder(group.source, 24)
            withTimeout(10.seconds) { reportSent.await() }
            recipient.start()
            withTimeout(8.seconds) { warming.await() }
            assertFalse(decision.isCompleted)
            kafkaMetadataAvailable.set(true)
            val overload = withTimeout(5.seconds) { decision.await() }
            assertEquals(TrafficWarmupOverloadDecision.COMPLETE_EARLY, overload.decision)
            assertEquals(group.id, overload.groupId)
            sourceGate.complete(Unit)
            withTimeout(15.seconds) { recipient.awaitReady() }
        } finally {
            sourceGate.complete(Unit)
            try { recipient.stop() } finally { donor.stop() }
        }
    }

    @Test
    fun `a short startup pause leaves a peer warming and a continuing pause ends it at the boundary`() = runBlocking {
        val namespace = unique("overload-startup")
        val control = unique("control")
        val groupId = unique("group")
        val records = Group(unique("source"), unique("warmup"), groupId, "records")
        val pressure = Group(unique("pressure"), unique("pressure-warmup"), groupId, "pressure")
        createTopics(control, records.source, records.destination, pressure.source, pressure.destination)
        val firstGate = CompletableDeferred<Unit>()
        val secondGate = CompletableDeferred<Unit>()
        val gate = AtomicReference(firstGate)
        val backpressure = Channel<BackpressureAction>(Channel.UNLIMITED)
        val handled = CopyOnWriteArrayList<Int>()
        val sourceReport = CompletableDeferred<MainGroupOverload>()
        val metrics = object : ConsumerMetrics<String, String> {
            override fun onBackpressurePauseResume(action: BackpressureAction, partitionsCount: Int) {
                backpressure.trySend(action)
            }
        }
        val pressureContext = faultInjectionContext(namespace, control, configure = {
            overloadStartupGrace = 15.seconds
        }, send = { message ->
            send(message).also {
                if (message is MainGroupOverload && message.queueFillFraction != null) sourceReport.complete(message)
            }
        })
        val busy = consumer(pressureContext, pressure, metrics) {
            gate.get().await()
            handled += it
        }
        val donor = consumer(overloadContext(namespace, control), records)
        val warming = CompletableDeferred<Unit>()
        val decision = CompletableDeferred<TrafficWarmupOverloadEvent>()
        val recipient = consumer(faultInjectionContext(namespace, control, configure = {
            warmupDuration = 30.seconds
            onLifecycleEvent {
                if (it.phase == TrafficWarmupLifecyclePhase.WARMING) warming.complete(Unit)
                if (it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION) decision.complete(checkNotNull(it.overload))
            }
        }), records)
        try {
            donor.start()
            withTimeout(15.seconds) { donor.awaitReady() }
            busy.start()
            withTimeout(15.seconds) { busy.awaitReady() }
            val firstAssignment = busy.runtimeControl.awaitFirstPartitionAssignment()
            recipient.start()
            withTimeout(8.seconds) { warming.await() }

            produceInOrder(pressure.source, 24)
            withTimeout(4.seconds) { while (backpressure.receive() != BackpressureAction.PAUSE) Unit }
            firstGate.complete(Unit)
            withTimeout(4.seconds) { while (backpressure.receive() != BackpressureAction.RESUME) Unit }
            awaitFor { handled.size == 24 }
            assertFalse(sourceReport.isCompleted)
            assertFalse(decision.isCompleted)

            gate.set(secondGate)
            produceInOrder(pressure.source, 24, start = 24)
            withTimeout(4.seconds) { while (backpressure.receive() != BackpressureAction.PAUSE) Unit }
            assertTrue(System.currentTimeMillis() - firstAssignment < 15_000)
            val outcome = withTimeout(15.seconds) { decision.await() }
            val report = withTimeout(3.seconds) { sourceReport.await() }
            assertTrue(report.detectedAtMillis - firstAssignment in 14_900L..15_100L)
            assertEquals(TrafficWarmupOverloadDecision.COMPLETE_EARLY, outcome.decision)
            assertEquals(pressure.participant, outcome.sourceParticipantId)
            secondGate.complete(Unit)
            withTimeout(15.seconds) { recipient.awaitReady() }
        } finally {
            firstGate.complete(Unit)
            secondGate.complete(Unit)
            consumerContainer(recipient, busy, donor).stop()
        }
    }

    @Test
    fun `a recent pause skips warmup after resume and a later peer warms after expiration`() = runBlocking {
        val namespace = unique("overload")
        val control = unique("control")
        val busy = Group(unique("busy-source"), unique("busy-warmup"), unique("busy-group"), "busy")
        val healthy = Group(unique("healthy-source"), unique("healthy-warmup"), unique("healthy-group"), "healthy")
        createTopicsWithPartitions(mapOf(control to 1, busy.source to 3, busy.destination to 1,
            healthy.source to 2, healthy.destination to 1))
        val gate = CompletableDeferred<Unit>()
        val reportSent = CompletableDeferred<Unit>()
        val resumed = CompletableDeferred<Unit>()
        val cleared = CompletableDeferred<Unit>()
        val donorContext = faultInjectionContext(namespace, control, configure = {
            overloadStartupGrace = Duration.ZERO
            overloadPauseHold = 12.seconds
        }) { message ->
            send(message).also {
                if (message is MainGroupOverload) {
                    if (message.queueFillFraction != null) {
                        if (!reportSent.isCompleted) send(message)
                        reportSent.complete(Unit)
                    } else cleared.complete(Unit)
                }
            }
        }
        val metrics = object : ConsumerMetrics<String, String> {
            override fun onBackpressurePauseResume(action: BackpressureAction, partitionsCount: Int) {
                if (action == BackpressureAction.RESUME) resumed.complete(Unit)
            }
        }
        val donor = consumerContainer(
            consumer(donorContext, busy, metrics) { gate.await() },
            consumer(donorContext, healthy)
        )
        val events = CopyOnWriteArrayList<TrafficWarmupLifecycleEvent>()
        val recipientContext = overloadContext(namespace, control, events::add)
        val recipient = consumerContainer(consumer(recipientContext, busy), consumer(recipientContext, healthy))
        val laterWarming = CompletableDeferred<Unit>()
        val later = consumer(overloadContext(namespace, control) {
            if (it.phase == TrafficWarmupLifecyclePhase.WARMING) laterWarming.complete(Unit)
        }, busy)
        try {
            donor.start()
            withTimeout(15.seconds) { donor.awaitReady() }
            produceInOrder(busy.source, 24)
            withTimeout(10.seconds) { reportSent.await() }
            gate.complete(Unit)
            withTimeout(5.seconds) { resumed.await() }
            assertFalse(cleared.isCompleted)
            recipient.start()
            awaitFor {
                events.any { it.overload?.decision == TrafficWarmupOverloadDecision.SKIP } &&
                    events.any { it.phase == TrafficWarmupLifecyclePhase.WARMING }
            }
            withTimeout(15.seconds) { recipient.awaitReady() }
            awaitFor { events.any { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_MAIN_ASSIGNED } }
            val decisions = events.filter { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION }
            assertEquals(listOf(busy.id), decisions.map { it.overload?.groupId })
            val assignment = events.single { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_MAIN_ASSIGNED }
            assertEquals("busy", assignment.participantId)
            assertTrue(checkNotNull(assignment.overload?.assignmentDelayMillis) >= 0)
            assertTrue(events.any { it.phase == TrafficWarmupLifecyclePhase.COMPLETING })
            withTimeout(15.seconds) { cleared.await() }
            later.start()
            withTimeout(10.seconds) { laterWarming.await() }
        } finally {
            gate.complete(Unit)
            try { later.stop() } finally {
                try { recipient.stop() } finally { donor.stop() }
            }
        }
    }

    @Test
    fun `both warming peers drain on overload and finish the delegated key in order`() = runBlocking {
        val namespace = unique("overload-drain")
        val control = unique("control")
        val group = Group(unique("source"), unique("warmup"), unique("group"), "records")
        createTopicsWithPartitions(mapOf(control to 1, group.source to 3, group.destination to 1))
        val recipientHandling = CompletableDeferred<Int>()
        val finishDelegation = CompletableDeferred<Unit>()
        val donorActive = CopyOnWriteArrayList<WarmupSessionId>()
        val handled = CopyOnWriteArrayList<Int>()
        val events = List(2) { CopyOnWriteArrayList<TrafficWarmupLifecycleEvent>() }
        val donorContext = faultInjectionContext(namespace, control, configure = { overloadStartupGrace = Duration.ZERO }) { message ->
            send(message).also {
                if (message is WarmupLivenessProbe && message.reply) donorActive.addIfAbsent(message.sessionId)
            }
        }
        val donor = consumer(donorContext, group) { handled += it }
        val peers = events.mapIndexed { peer, lifecycle ->
            consumer(overloadContext(namespace, control, lifecycle::add), group) { index ->
                recipientHandling.complete(peer)
                finishDelegation.await()
                handled += index
            }
        }
        val recipients = consumerContainer(*peers.toTypedArray())
        try {
            donor.start()
            withTimeout(15.seconds) { donor.awaitReady() }
            recipients.start()
            awaitFor { donorActive.size == peers.size }
            produceInOrder(group.source, count = 1)
            val handlingPeer = withTimeout(10.seconds) { recipientHandling.await() }
            produceInOrder(group.source, count = 23, start = 1)
            awaitFor {
                events.all { lifecycle -> lifecycle.any { it.phase == TrafficWarmupLifecyclePhase.COMPLETING } }
            }
            assertTrue(handled.isEmpty())
            assertFalse(events[handlingPeer].any { it.phase == TrafficWarmupLifecyclePhase.MAIN_READY })
            events.forEach { lifecycle ->
                val decision = lifecycle.single { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION }
                assertEquals(TrafficWarmupOverloadDecision.COMPLETE_EARLY, decision.overload?.decision)
            }
            finishDelegation.complete(Unit)
            withTimeout(15.seconds) { recipients.awaitReady() }
            awaitFor { handled.size >= 24 }
            assertEquals((0 until 24).toList(), handled.toList())
        } finally {
            finishDelegation.complete(Unit)
            try { recipients.stop() } finally { donor.stop() }
        }
    }

    private data class Group(val source: String, val destination: String, val id: String, val participant: String)

    private fun overloadContext(
        contextNamespace: String,
        control: String,
        observer: (TrafficWarmupLifecycleEvent) -> Unit = {}
    ) = trafficWarmupContext {
        namespace = contextNamespace
        controlTopic = control
        controlConsumerProperties = kafkaConnection()
        controlProducerProperties = kafkaConnection()
        offerWindow = 400.milliseconds
        overloadStartupGrace = Duration.ZERO
        warmupDuration = 8.seconds
        onLifecycleEvent(observer)
    }

    private fun consumer(
        context: TrafficWarmupContext,
        group: Group,
        consumerMetrics: ConsumerMetrics<String, String>? = null,
        handler: suspend (Int) -> Unit = {}
    ) = coroutinesKafkaConsumer<String, String>(consumerProperties(group.id, StringDeserializer::class.java)) {
        topics(group.source)
        workerConcurrency = 1
        workChannelCapacity = 4
        consumerMetrics?.let { metrics = it }
        processingMode = ProcessingMode.AT_LEAST_ONCE_KEY_ORDERING
        commitIntervalMs = 25
        commitRecordsThreshold = 1
        handle { handler(it.value().toInt()) }
        trafficWarmup(context, group.participant) {
            mapTopic(group.source, group.destination)
            warmupConsumerProperties = warmupConsumerConnection()
            forwardingProducerProperties = forwardingConnection(StringSerializer::class.java)
        }
    }

    private fun produceInOrder(topic: String, count: Int, start: Int = 0) {
        KafkaProducer(kafkaConnection(), StringSerializer(), StringSerializer()).use { producer ->
            repeat(count) { index -> producer.send(ProducerRecord(topic, 0, "key", (start + index).toString())) }
            producer.flush()
        }
    }
}
