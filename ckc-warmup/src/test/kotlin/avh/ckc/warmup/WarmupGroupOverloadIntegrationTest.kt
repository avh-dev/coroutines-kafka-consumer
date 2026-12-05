package avh.ckc.warmup

import avh.ckc.core.ProcessingMode
import avh.ckc.core.consumerContainer
import avh.ckc.core.coroutinesKafkaConsumer
import avh.ckc.warmup.protocol.MainGroupOverload
import avh.ckc.warmup.protocol.WarmupLivenessProbe
import avh.ckc.warmup.protocol.WarmupSessionId
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlinx.coroutines.CompletableDeferred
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
            overloadSustainDuration = 600.milliseconds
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
            overloadSustainDuration = 600.milliseconds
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
    fun `a new peer sees an existing overload while a different group in the same context still warms`() = runBlocking {
        val namespace = unique("overload")
        val control = unique("control")
        val busy = Group(unique("busy-source"), unique("busy-warmup"), unique("busy-group"), "busy")
        val healthy = Group(unique("healthy-source"), unique("healthy-warmup"), unique("healthy-group"), "healthy")
        createTopicsWithPartitions(mapOf(control to 1, busy.source to 2, busy.destination to 1,
            healthy.source to 2, healthy.destination to 1))
        val gate = CompletableDeferred<Unit>()
        val reportSent = CompletableDeferred<Unit>()
        val donorContext = faultInjectionContext(namespace, control, configure = { overloadSustainDuration = 600.milliseconds }) { message ->
            send(message).also {
                if (message is MainGroupOverload && message.queueFillFraction != null) {
                    if (!reportSent.isCompleted) send(message)
                    reportSent.complete(Unit)
                }
            }
        }
        val donor = consumerContainer(
            consumer(donorContext, busy) { gate.await() },
            consumer(donorContext, healthy)
        )
        val events = CopyOnWriteArrayList<TrafficWarmupLifecycleEvent>()
        val recipientContext = overloadContext(namespace, control, events::add)
        val recipient = consumerContainer(consumer(recipientContext, busy), consumer(recipientContext, healthy))
        try {
            donor.start()
            withTimeout(15.seconds) { donor.awaitReady() }
            produceInOrder(busy.source, 24)
            // The assignment startup reads this report from history. Keep the queue full across the join.
            withTimeout(10.seconds) { reportSent.await() }
            recipient.start()
            awaitFor {
                events.any { it.overload?.decision == TrafficWarmupOverloadDecision.SKIP } &&
                    events.any { it.phase == TrafficWarmupLifecyclePhase.WARMING }
            }
            gate.complete(Unit)
            withTimeout(15.seconds) { recipient.awaitReady() }
            awaitFor { events.any { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_MAIN_ASSIGNED } }
            val decisions = events.filter { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_DECISION }
            assertEquals(listOf(busy.id), decisions.map { it.overload?.groupId })
            val assignment = events.single { it.phase == TrafficWarmupLifecyclePhase.OVERLOAD_MAIN_ASSIGNED }
            assertEquals("busy", assignment.participantId)
            assertTrue(checkNotNull(assignment.overload?.assignmentDelayMillis) >= 0)
            assertTrue(events.any { it.phase == TrafficWarmupLifecyclePhase.COMPLETING })
        } finally {
            gate.complete(Unit)
            try { recipient.stop() } finally { donor.stop() }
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
        val donorContext = faultInjectionContext(namespace, control, configure = { overloadSustainDuration = 600.milliseconds }) { message ->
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
            produceInOrder(group.source, 24)
            val handlingPeer = withTimeout(10.seconds) { recipientHandling.await() }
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
        overloadSustainDuration = 600.milliseconds
        warmupDuration = 8.seconds
        onLifecycleEvent(observer)
    }

    private fun consumer(
        context: TrafficWarmupContext,
        group: Group,
        handler: suspend (Int) -> Unit = {}
    ) = coroutinesKafkaConsumer<String, String>(consumerProperties(group.id, StringDeserializer::class.java)) {
        topics(group.source)
        workerConcurrency = 1
        workChannelCapacity = 4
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

    private fun produceInOrder(topic: String, count: Int) {
        KafkaProducer(kafkaConnection(), StringSerializer(), StringSerializer()).use { producer ->
            repeat(count) { index -> producer.send(ProducerRecord(topic, 0, "key", index.toString())) }
            producer.flush()
        }
    }
}
