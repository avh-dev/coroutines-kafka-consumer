package avh.ckc.spring

import avh.ckc.warmup.TrafficWarmupAttemptOutcome
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import org.springframework.boot.actuate.health.HealthIndicator
import org.springframework.boot.actuate.health.Status
import org.springframework.boot.test.context.assertj.AssertableApplicationContext
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

@Testcontainers(disabledWithoutDocker = true)
class CkcWarmupKafkaTest {
    private lateinit var logs: WarmupDebugLogs

    @BeforeEach
    fun captureWarmupLogs() {
        logs = WarmupDebugLogs()
    }

    @AfterEach
    fun restoreLogging() {
        logs.close()
    }

    @Test
    fun `shared context reports one result and logs confirmed forwarding coordinates`() {
        val topics = createTopics()
        val donor = WarmupTestEvents()
        val recipient = WarmupTestEvents()
        kafkaRunner(topics, donor, "donor")
            .withPropertyValues("ckc.metrics.implementation=CUSTOM")
            .run { donorContext ->
                assertColdStartup(donorContext, donor)
                kafkaRunner(topics, recipient, "recipient")
                    .withPropertyValues("ckc.consumers.batches.auto-startup=false")
                    .run { recipientContext ->
                        val registry = recipientContext.getBean(CkcConsumerRegistry::class.java)
                        assertThat(registry.isRunning("orders")).isTrue()
                        assertThat(registry.isRunning("batches")).isFalse()
                        assertThat(warmupState(recipientContext, "orders")["mainReady"]).isEqualTo(false)
                        registry.start("batches")
                        awaitWarming("recipient")
                        assertThat(warmupState(recipientContext, "orders")["mainReady"]).isEqualTo(false)
                        assertThat(warmupState(recipientContext, "batches")["mainReady"]).isEqualTo(false)

                        val destinations = mapOf(topics.warmupOrders to topics.orders, topics.warmupBatches to topics.batches)
                        val sourceOffsets = mutableMapOf<Pair<String, String>, Long>()
                        withProducer { producer ->
                            runBlocking {
                                withTimeout(8_000) {
                                    var batch = 0
                                    while (!recipient.processed.map { it.topic() }.containsAll(destinations.keys)) {
                                        destinations.values.forEach { source ->
                                            val value = "delegated-$batch"
                                            sourceOffsets[source to value] = produce(producer, source, value)
                                        }
                                        batch++
                                        delay(150)
                                    }
                                }
                            }
                        }

                        assertMainReady(recipientContext, "orders", "batches")
                        val attempt = recipient.attempts.single()
                        assertThat(attempt.contextName).isEqualTo("shared")
                        assertThat(attempt.result.outcome).isEqualTo(TrafficWarmupAttemptOutcome.SUCCESS)
                        assertThat(attempt.result.reasonCode).isNull()
                        assertThat(attempt.result.durationMillis).isPositive()
                        assertThat(attempt.result.processedRecords).isGreaterThanOrEqualTo(2)
                        val sessionId = checkNotNull(attempt.result.sessionId)
                        await {
                            logs.lifecycle("recipient").count { it.startsWith("Warm-up lifecycle: phase=MAIN_READY,") } == 2
                        }
                        val lifecycle = logs.lifecycle("recipient").map { it.substringBefore(", recoveryDurationMillis") }
                        val finishedLine = "Warm-up lifecycle: phase=RECIPIENT_FINISHED, " +
                            "participantId=null, sessionId=$sessionId, reasonCode=null"
                        assertThat(lifecycle).containsSubsequence(
                            "Warm-up lifecycle: phase=WARMING, participantId=null, sessionId=$sessionId, reasonCode=null",
                            "Warm-up lifecycle: phase=COMPLETING, participantId=null, sessionId=$sessionId, reasonCode=null",
                            finishedLine
                        )
                        assertThat(lifecycle.drop(lifecycle.indexOf(finishedLine) + 1)).contains(
                            "Warm-up lifecycle: phase=MAIN_READY, participantId=orders, sessionId=null, reasonCode=null",
                            "Warm-up lifecycle: phase=MAIN_READY, participantId=batches, sessionId=null, reasonCode=null"
                        )
                        assertThat(lifecycle.none { it.startsWith("Warm-up lifecycle: phase=COLD_FALLBACK,") }).isTrue()
                        destinations.forEach { (destination, source) ->
                            val processed = recipient.processed.first { it.topic() == destination }
                            val sourceOffset = checkNotNull(sourceOffsets[source to processed.value()])
                            val consumerName = if (source == topics.orders) "orders" else "batches"
                            val append = "Warm-up record forwarded: sessionId=$sessionId, " +
                                "source=$source-0@$sourceOffset, " +
                                "destination=$destination-${processed.partition()}@${processed.offset()}"
                            assertThat(logs.messages("avh.ckc.warmup.forwarding").filter { it == append }).containsExactly(append)

                            val meters = donorContext.getBean(SimpleMeterRegistry::class.java)
                            assertThat(meters.get("custom.ckc.warmup.delegated")
                                .tags("consumer_id", consumerName, "topic", source).counter().count())
                                .isGreaterThanOrEqualTo(1.0)
                        }
                    }
            }
    }

    @Test
    fun `late manual start joins the main group after the shared participant deadline`() {
        val topics = createTopics()
        val events = WarmupTestEvents()
        kafkaRunner(topics, events, "late")
            .withPropertyValues(
                "ckc.consumers.batches.auto-startup=false",
                "ckc.warmup.contexts.shared.participant-start-timeout=250ms"
            )
            .run { context ->
                assertMainReady(context, "orders")
                assertThat(warmupState(context, "batches")["mainReady"]).isEqualTo(false)
                val attempt = events.attempts.single().result
                assertThat(attempt.outcome).isEqualTo(TrafficWarmupAttemptOutcome.TIMEOUT)
                assertThat(attempt.reasonCode).isEqualTo("participant_start_timeout")
                assertThat(attempt.sessionId).isNull()
                assertThat(attempt.durationMillis).isNull()
                assertThat(attempt.processedRecords).isNull()
                context.getBean(CkcConsumerRegistry::class.java).start("batches")
                assertMainReady(context, "orders", "batches")
                assertThat(events.attempts.map { it.result }).containsExactly(attempt)
            }
    }

    private class WarmupDebugLogs : AppenderBase<ILoggingEvent>(), AutoCloseable {
        private val loggers = listOf("avh.ckc.warmup.lifecycle", "avh.ckc.warmup.forwarding")
            .map { LoggerFactory.getLogger(it) as Logger }
            .associateWith { it.level }
        private val messages = CopyOnWriteArrayList<Pair<String, String>>()

        init {
            start()
            loggers.keys.forEach { logger ->
                logger.addAppender(this)
                logger.level = Level.DEBUG
            }
        }

        override fun append(event: ILoggingEvent) {
            if (event.level == Level.DEBUG) messages += event.loggerName to event.formattedMessage
        }

        fun messages(loggerName: String): List<String> = messages.filter { it.first == loggerName }.map { it.second }

        fun lifecycle(instance: String): List<String> =
            messages("avh.ckc.warmup.lifecycle").filter { ", instanceId=$instance, " in it }

        override fun close() {
            loggers.forEach { (logger, level) ->
                logger.level = level
                logger.detachAppender(this)
            }
            stop()
        }
    }

    @Test
    fun `attempt results identify both consumer groups when discovery never starts`() {
        val topics = createTopics()
        val events = WarmupTestEvents()
        kafkaRunner(topics, events, "two-groups")
            .withPropertyValues(
                "ckc.consumers.batches.group-id=${topics.batches}",
                "ckc.consumers.batches.auto-startup=false",
                "ckc.warmup.contexts.shared.participant-start-timeout=250ms"
            )
            .run { context ->
                assertMainReady(context, "orders")
                await { events.attempts.size >= 2 }
                val attempts = events.attempts.toList()
                assertThat(attempts.map { it.result.participantIds })
                    .containsExactlyInAnyOrder(setOf("orders"), setOf("batches"))
                for (attempt in attempts) {
                    assertThat(attempt.contextName).isEqualTo("shared")
                    assertThat(attempt.result.outcome).isEqualTo(TrafficWarmupAttemptOutcome.TIMEOUT)
                    assertThat(attempt.result.reasonCode).isEqualTo("participant_start_timeout")
                    assertThat(attempt.result.sessionId).isNull()
                }

                context.getBean(CkcConsumerRegistry::class.java).start("batches")
                assertMainReady(context, "orders", "batches")
                assertThat(events.attempts).containsExactlyInAnyOrderElementsOf(attempts)
            }
    }

    @Test
    fun `stopping a participant during warming releases it and lets the other start cold`() {
        val topics = createTopics()
        val donor = WarmupTestEvents()
        val recipient = WarmupTestEvents()
        val exited = AtomicInteger()
        kafkaRunner(topics, donor, "donor").run { donorContext ->
            assertColdStartup(donorContext, donor)
            kafkaRunner(topics, recipient, "stopping")
                .withPropertyValues("ckc.warmup.contexts.shared.warmup-duration=30s")
                .withBean(CkcTerminalFailureExitHandler::class.java, { CkcTerminalFailureExitHandler { exited.incrementAndGet() } })
                .withBean(CkcTerminalFailureHaltHandler::class.java, { CkcTerminalFailureHaltHandler { exited.incrementAndGet() } })
                .run { context ->
                    val registry = context.getBean(CkcConsumerRegistry::class.java)
                    awaitWarming("stopping")
                    registry.stop("orders")

                    assertThat(registry.isRunning("orders")).isFalse()
                    assertThat(warmupState(context, "orders"))
                        .isEqualTo(mapOf("context" to "shared", "mainReady" to false))
                    val attempt = recipient.attempts.single().result
                    assertThat(attempt.reasonCode).isEqualTo("participant_stopped")
                    assertThat(attempt.outcome).isEqualTo(TrafficWarmupAttemptOutcome.SKIPPED)
                    assertMainReady(context, "batches")
                    assertThat(exited.get()).isZero()
                    val health = context.getBean("ckcHealthIndicator", HealthIndicator::class.java)
                    assertThat(health.health().details["failedConsumers"]).isEqualTo(emptyList<String>())
                }
        }
    }

    @Test
    fun `stopping during warming reports an error when recipient cleanup is incomplete`() {
        val topics = createTopics()
        val donor = WarmupTestEvents()
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val recipient = WarmupTestEvents { record ->
            if (record.topic() == topics.warmupOrders) {
                entered.complete(Unit)
                withContext(NonCancellable) { release.await() }
            }
        }

        kafkaRunner(topics, donor, "donor").run { donorContext ->
            assertColdStartup(donorContext, donor)
            kafkaRunner(topics, recipient, "stop-cleanup")
                .withPropertyValues(
                    "ckc.lifecycle.terminal-failure-action=REPORT_ONLY",
                    "ckc.warmup.contexts.shared.warmup-duration=30s",
                    "ckc.warmup.contexts.shared.completion-timeout=2s",
                    "ckc.warmup.contexts.shared.delegation-timeout=30s"
                )
                .run { context ->
                    try {
                        awaitWarming("stop-cleanup")
                        withProducer { producer ->
                            runBlocking {
                                withTimeout(6_000) {
                                    while (!entered.isCompleted) {
                                        produce(producer, topics.orders, "hold")
                                        delay(150)
                                    }
                                }
                            }
                        }
                        val registry = context.getBean(CkcConsumerRegistry::class.java)
                        assertThatThrownBy { registry.stop("orders") }.hasStackTraceContaining("cleanup")

                        val attempt = recipient.attempts.single().result
                        assertThat(attempt.reasonCode).isEqualTo("participant_stopped")
                        assertThat(attempt.outcome).isEqualTo(TrafficWarmupAttemptOutcome.ERROR)
                        assertThat(warmupState(context, "batches")["mainReady"]).isEqualTo(false)
                        assertThat((context.consumerDetails("batches")["runtime"] as Map<*, *>)["started"])
                            .isEqualTo(false)
                    } finally {
                        release.complete(Unit)
                    }
                }
        }
    }

    @Test
    fun `report only reports incomplete recipient cleanup as down before main starts`() {
        val topics = createTopics()
        val donor = WarmupTestEvents()
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val recipient = WarmupTestEvents { record ->
            if (record.topic() == topics.warmupOrders) {
                entered.complete(Unit)
                withContext(NonCancellable) { release.await() }
            }
        }

        kafkaRunner(topics, donor, "donor").run { donorContext ->
            assertColdStartup(donorContext, donor)
            kafkaRunner(topics, recipient, "cleanup-timeout")
                .withPropertyValues(
                    "ckc.lifecycle.terminal-failure-action=REPORT_ONLY",
                    "ckc.warmup.contexts.shared.warmup-duration=8s",
                    "ckc.warmup.contexts.shared.completion-timeout=2s",
                    "ckc.warmup.contexts.shared.delegation-timeout=30s"
                )
                .run { context ->
                    try {
                        awaitWarming("cleanup-timeout")
                        withProducer { producer ->
                            runBlocking {
                                withTimeout(6_000) {
                                    while (!entered.isCompleted) {
                                        produce(producer, topics.orders, "hold")
                                        delay(150)
                                    }
                                }
                            }
                        }

                        val health = context.getBean("ckcHealthIndicator", HealthIndicator::class.java)
                        await {
                            val failed = health.health().details["failedConsumers"] as List<*>
                            failed.containsAll(listOf("orders", "batches"))
                        }
                        assertThat(health.health().status).isEqualTo(Status.DOWN)
                        assertThat(context.isActive).isTrue()
                        val details = context.consumerDetails("orders")
                        val failure = details["terminalFailure"] as Map<*, *>
                        assertThat(failure["message"] as String)
                            .contains("Warm-up cleanup incomplete", "recipient_consumer_forced_cleanup_timeout")
                        val mainRuntime = details["runtime"] as Map<*, *>
                        assertThat(mainRuntime["started"]).isEqualTo(false)
                        assertThat(mainRuntime["failed"]).isEqualTo(false)
                        assertThat(warmupState(context, "orders")["mainReady"]).isEqualTo(false)
                    } finally {
                        release.complete(Unit)
                    }
                }
        }
    }

    @Test
    fun `main shutdown drain timeout invokes the exit handler after a named stop`() {
        val topics = createTopics()
        val entered = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()
        val exited = CompletableDeferred<Int>()
        val events = WarmupTestEvents { record ->
            if (record.topic() == topics.orders) {
                entered.complete(Unit)
                release.await()
            }
        }
        kafkaRunner(topics, events, "drain-timeout")
            .withPropertyValues(
                "ckc.warmup.enabled=false",
                "ckc.consumers.orders.shutdown-drain-timeout=500ms"
            )
            .withBean(CkcTerminalFailureExitHandler::class.java, { CkcTerminalFailureExitHandler { exited.complete(it) } })
            .withBean(CkcTerminalFailureHaltHandler::class.java, { CkcTerminalFailureHaltHandler { } })
            .run { context ->
                val registry = context.getBean(CkcConsumerRegistry::class.java)
                val health = context.getBean("ckcHealthIndicator", HealthIndicator::class.java)
                runBlocking {
                    try {
                        withProducer { producer -> produce(producer, topics.orders, "hold-main") }
                        withTimeout(10_000) { entered.await() }

                        val stop = async(Dispatchers.IO) { runCatching { registry.stop("orders") } }
                        try {
                            withTimeout(10_000) {
                                while (health.health().status != Status.DOWN) delay(25)
                            }
                        } finally {
                            release.complete(Unit)
                        }
                        val shutdownError = stop.await().exceptionOrNull() as CkcConsumersShutdownException
                        assertThat(shutdownError.failures["orders"]).isInstanceOf(TimeoutCancellationException::class.java)
                        assertThat(withTimeout(10_000) { exited.await() }).isEqualTo(1)
                    } finally {
                        release.complete(Unit)
                    }
                }
            }
    }

    @Test
    fun `disabled warmup consumes main records without looking up the warmup connection`() {
        val topics = createTopics()
        val events = WarmupTestEvents()
        kafkaRunner(topics, events, "disabled")
            .withPropertyValues("ckc.warmup.enabled=false", "ckc.warmup.contexts.shared.control-cluster=unknown")
            .run { context ->
                assertThat(context).hasNotFailed()
                withProducer { producer -> produce(producer, topics.orders, "main") }
                await { events.processed.any { it.topic() == topics.orders && it.value() == "main" } }
                assertThat(context.consumerDetails("orders")).doesNotContainKey("warmup")
                assertThat(events.attempts).isEmpty()
            }
    }

    private fun assertColdStartup(context: AssertableApplicationContext, events: WarmupTestEvents) {
        assertMainReady(context, "orders", "batches")
        val attempt = events.attempts.single().result
        assertThat(attempt.outcome).isEqualTo(TrafficWarmupAttemptOutcome.SKIPPED)
        assertThat(attempt.reasonCode).isEqualTo("incomplete_donor_coverage")
        assertThat(attempt.sessionId).isNotBlank()
        assertThat(attempt.durationMillis).isNull()
        assertThat(attempt.processedRecords).isZero()
    }

    private fun assertMainReady(context: AssertableApplicationContext, vararg participants: String) {
        assertThat(context).hasNotFailed()
        await { participants.all { warmupState(context, it)["mainReady"] == true } }
        participants.forEach {
            assertThat(warmupState(context, it)).isEqualTo(mapOf("context" to "shared", "mainReady" to true))
        }
    }

    private fun awaitWarming(instance: String) = await {
        logs.lifecycle(instance).any { it.startsWith("Warm-up lifecycle: phase=WARMING,") }
    }

    private fun warmupState(context: AssertableApplicationContext, name: String): Map<*, *> =
        context.consumerDetails(name)["warmup"] as Map<*, *>

    private fun kafkaRunner(
        topics: WarmupTestTopics,
        events: WarmupTestEvents,
        instance: String
    ): ApplicationContextRunner =
        warmupTestRunner(events)
            .withPropertyValues(*topics.properties(true))
            .withPropertyValues(
                "ckc.clusters.main.kafka-properties[bootstrap.servers]=${main.bootstrapServers}",
                "ckc.clusters.control.kafka-properties[bootstrap.servers]=${control.bootstrapServers}",
                "ckc.clusters.destination.kafka-properties[bootstrap.servers]=${destination.bootstrapServers}",
                "ckc.consumers.orders.group-id=${topics.orders}",
                "ckc.consumers.batches.group-id=${topics.orders}",
                "ckc.warmup.contexts.shared.instance-id=$instance"
            )

    private fun createTopics(): WarmupTestTopics {
        val topics = WarmupTestTopics("starter-${UUID.randomUUID()}")
        createTopics(main, topics.orders, topics.batches)
        createTopics(control, topics.control)
        createTopics(destination, topics.warmupOrders, topics.warmupBatches)
        return topics
    }

    private fun createTopics(kafka: KafkaContainer, vararg topics: String) {
        Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).use { admin ->
            admin.createTopics(topics.map { NewTopic(it, 1, 1.toShort()) }).all().get(10, TimeUnit.SECONDS)
        }
    }

    private fun <T> withProducer(block: (KafkaProducer<String, String>) -> T): T =
        KafkaProducer(
            mapOf(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to main.bootstrapServers),
            StringSerializer(),
            StringSerializer()
        ).use(block)

    private fun produce(producer: KafkaProducer<String, String>, topic: String, value: String): Long =
        producer.send(ProducerRecord(topic, "key", value)).get(5, TimeUnit.SECONDS).offset()

    private fun await(condition: () -> Boolean) = runBlocking {
        withTimeout(30_000) {
            while (!condition()) delay(25)
        }
    }

    companion object {
        private val image = DockerImageName.parse("apache/kafka-native:3.8.0")

        @Container
        @JvmStatic
        val main = KafkaContainer(image)

        @Container
        @JvmStatic
        val control = KafkaContainer(image)

        @Container
        @JvmStatic
        val destination = KafkaContainer(image)
    }
}
