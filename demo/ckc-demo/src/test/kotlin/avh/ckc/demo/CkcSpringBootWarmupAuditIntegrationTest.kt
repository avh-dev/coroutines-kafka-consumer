package avh.ckc.demo

import avh.ckc.demo.audit.auditTopicId
import avh.ckc.demo.proto.OrderLifecycleEvent
import avh.ckc.demo.serialization.OrderLifecycleEventSerializer
import avh.ckc.spring.CkcWarmupAttemptResultEvent
import avh.ckc.warmup.TrafficWarmupAttemptOutcome
import avh.ckc.warmup.TrafficWarmupAttemptResult
import ch.qos.logback.classic.Level
import ch.qos.logback.classic.Logger
import ch.qos.logback.classic.spi.ILoggingEvent
import ch.qos.logback.core.AppenderBase
import io.micrometer.core.instrument.MeterRegistry
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit.SECONDS
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import org.junit.jupiter.api.Test
import org.slf4j.LoggerFactory
import org.springframework.boot.WebApplicationType
import org.springframework.boot.actuate.health.HealthIndicator
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.context.ApplicationListener
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.PayloadApplicationEvent
import org.springframework.core.env.StandardEnvironment
import org.springframework.core.env.SystemEnvironmentPropertySource
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName

@Testcontainers(disabledWithoutDocker = true)
class CkcSpringBootWarmupAuditIntegrationTest {
    @Test
    fun `starter audits the original offset after warmup delegation with CKC metrics disabled`() {
        val connection = mapOf("bootstrap.servers" to kafka.bootstrapServers)
        Admin.create(connection).use { admin ->
            val topics = listOf(
                DemoTopics.ORDER_EVENTS, DemoTopics.BATCH_EVENTS, DemoTopics.CAULDRON_EVENTS,
                DemoTopics.WARMUP_ORDER_EVENTS, DemoTopics.WARMUP_BATCH_EVENTS, DemoTopics.WARMUP_CAULDRON_EVENTS,
                DemoTopics.WARMUP_CONTROL
            )
            admin.createTopics(topics.map { NewTopic(it, 1, 1.toShort()) }).all().get(10, SECONDS)
        }

        val audit = CopyOnWriteArrayList<List<String>>()
        val appender = object : AppenderBase<ILoggingEvent>() {
            override fun append(event: ILoggingEvent) {
                audit += event.formattedMessage.split('|')
            }
        }
        val logger = LoggerFactory.getLogger("AUDIT_TCP") as Logger
        val diagnostics = CopyOnWriteArrayList<WarmupLog>()
        val diagnosticsAppender = object : AppenderBase<ILoggingEvent>() {
            override fun append(event: ILoggingEvent) {
                val message = event.formattedMessage
                if (message.startsWith("Warm-up lifecycle:") || message.startsWith("Warm-up record forwarded:")) {
                    diagnostics += WarmupLog(event.loggerName, event.level, message)
                }
            }
        }
        val root = LoggerFactory.getLogger(Logger.ROOT_LOGGER_NAME) as Logger

        val donor = WarmupEvents()
        val recipient = WarmupEvents()
        try {
            startApplication("donor", donor).use { donorContext ->
                await { mainReadiness(donorContext) == participants.associateWith { true } }
                assertEquals(TrafficWarmupAttemptOutcome.SKIPPED, donor.results.single().outcome)
                val recipientApplication = startApplication("recipient", recipient) {
                    appender.start()
                    logger.addAppender(appender)
                    diagnosticsAppender.start()
                    root.addAppender(diagnosticsAppender)
                }
                recipientApplication.use { recipientContext ->
                    await {
                        diagnostics.any {
                            it.logger == lifecycleLogger && it.level == Level.DEBUG &&
                                it.message.startsWith("Warm-up lifecycle: phase=WARMING,") &&
                                ", instanceId=recipient, " in it.message
                        }
                    }
                    assertEquals(participants.associateWith { false }, mainReadiness(recipientContext))
                    val publishedOffsets = mutableSetOf<Long>()
                    KafkaProducer(connection, StringSerializer(), OrderLifecycleEventSerializer()).use { producer ->
                        runBlocking {
                            withTimeout(8_000) {
                                var key = 0
                                while (diagnostics.none { forwarding.matches(it.message) }) {
                                    val record = ProducerRecord(
                                        DemoTopics.ORDER_EVENTS, "order-${key++}", OrderLifecycleEvent.getDefaultInstance()
                                    )
                                    publishedOffsets += producer.send(record).get(5, SECONDS).offset()
                                    delay(150)
                                }
                            }
                        }
                    }

                    await { mainReadiness(recipientContext) == participants.associateWith { true } }
                    val result = recipient.results.single()
                    assertEquals(TrafficWarmupAttemptOutcome.SUCCESS, result.outcome)
                    assertEquals(participants, result.participantIds)
                    assertNull(result.reasonCode)
                    val session = assertNotNull(result.sessionId)
                    val appends = diagnostics.filter { it.message.startsWith("Warm-up record forwarded: sessionId=$session,") }
                    assertTrue(appends.isNotEmpty())
                    assertEquals(appends.size, appends.distinctBy { it.message }.size)
                    assertTrue(appends.all { it.logger == forwardingLogger && it.level == Level.DEBUG })
                    assertTrue(diagnostics.filter { it.message.startsWith("Warm-up lifecycle:") }
                        .all { it.logger == lifecycleLogger && it.level == Level.DEBUG })
                    for (append in appends) {
                        val (_, sourceTopic, sourcePartition, sourceOffset, destinationTopic, destinationPartition, destinationOffset) =
                            assertNotNull(forwarding.matchEntire(append.message)).destructured
                        assertEquals(DemoTopics.ORDER_EVENTS, sourceTopic)
                        assertEquals(DemoTopics.WARMUP_ORDER_EVENTS, destinationTopic)
                        assertTrue(sourceOffset.toLong() in publishedOffsets)
                        val source = listOf("C", auditTopicId(sourceTopic).toString(), sourcePartition, sourceOffset)
                        val destination = listOf(
                            "C", auditTopicId(destinationTopic).toString(), destinationPartition, destinationOffset
                        )
                        val destinationAudits = audit.filter { it.take(4) == destination }
                        val sourceAudits = audit.filter { it.take(4) == source }
                        assertEquals(1, destinationAudits.size, "recipient audit for $destination")
                        assertEquals(1, sourceAudits.size, "donor audit for $source")
                        assertEquals(destinationAudits.single()[5], sourceAudits.single()[5])
                    }
                    val meters = recipientContext.getBean(MeterRegistry::class.java)
                    assertEquals(appends.size.toLong(), result.processedRecords)
                    assertEquals(appends.size.toDouble(), meters.get("demo.warmup.recipient.records")
                        .tags("outcome", "success", "attempt", session).gauge().value())
                    assertEquals(assertNotNull(result.durationMillis) / 1000.0, meters.get("demo.warmup.recipient.duration.seconds")
                        .tags("outcome", "success", "attempt", session).gauge().value())
                    for (context in listOf(donorContext, recipientContext)) {
                        val registry = context.getBean(MeterRegistry::class.java)
                        assertTrue(registry.meters.none { it.id.name.startsWith("demo.ckc.") })
                    }
                }
            }
        } finally {
            root.detachAppender(diagnosticsAppender)
            diagnosticsAppender.stop()
            logger.detachAppender(appender)
            appender.stop()
        }
    }

    private fun startApplication(
        instance: String,
        events: WarmupEvents,
        initialize: () -> Unit = {}
    ): ConfigurableApplicationContext =
        SpringApplicationBuilder(DemoApplication::class.java)
            .profiles("ckc-spring-boot")
            .web(WebApplicationType.NONE)
            .environment(StandardEnvironment().apply {
                val name = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME
                propertySources.replace(
                    name,
                    SystemEnvironmentPropertySource(name, mapOf("CKC_METRICS_ENABLED" to "false"))
                )
            })
            .listeners(events)
            .initializers({ initialize() })
            .run(
                "--KAFKA_ENABLED=true",
                "--KAFKA_BOOTSTRAP_SERVERS=${kafka.bootstrapServers}",
                "--TRAFFIC_WARMUP_ENABLED=true",
                "--TRAFFIC_WARMUP_INSTANCE_ID=$instance",
                "--TRAFFIC_WARMUP_CONTROL_KAFKA_BOOTSTRAP_SERVERS=${kafka.bootstrapServers}",
                "--TRAFFIC_WARMUP_DESTINATION_KAFKA_BOOTSTRAP_SERVERS=${kafka.bootstrapServers}",
                "--TRAFFIC_WARMUP_OFFER_WINDOW_MS=1000",
                "--TRAFFIC_WARMUP_DURATION_SECONDS=12",
                "--logging.level.$lifecycleLogger=DEBUG",
                "--logging.level.$forwardingLogger=DEBUG",
                "--AUDIT_LOG_ENABLED=true",
                "--demo.audit.enabled=\${AUDIT_LOG_ENABLED}",
                "--demo.consumers.processing-enabled=false",
                "--ckc.lifecycle.terminal-failure-action=REPORT_ONLY",
                "--spring.autoconfigure.exclude=com.linecorp.armeria.spring.ArmeriaAutoConfiguration," +
                    "com.linecorp.armeria.spring.actuate.ArmeriaSpringActuatorAutoConfiguration"
            )

    private fun mainReadiness(context: ConfigurableApplicationContext): Map<String, Boolean> {
        val health = context.getBean("ckcHealthIndicator", HealthIndicator::class.java).health()
        val consumers = health.details["consumers"] as Map<*, *>
        return participants.associateWith { name ->
            val consumer = consumers[name] as Map<*, *>
            val warmup = consumer["warmup"] as Map<*, *>
            warmup["mainReady"] == true
        }
    }

    private fun await(condition: () -> Boolean) = runBlocking {
        withTimeout(25_000) {
            while (!condition()) delay(25)
        }
    }

    private class WarmupEvents : ApplicationListener<PayloadApplicationEvent<*>> {
        val results = CopyOnWriteArrayList<TrafficWarmupAttemptResult>()

        override fun onApplicationEvent(event: PayloadApplicationEvent<*>) {
            val payload = event.payload
            if (payload is CkcWarmupAttemptResultEvent && payload.contextName == "demo") results += payload.result
        }
    }

    private data class WarmupLog(val logger: String, val level: Level, val message: String)

    companion object {
        private val participants = setOf("order-events", "batch-events", "cauldron-events")
        private const val lifecycleLogger = "avh.ckc.warmup.lifecycle"
        private const val forwardingLogger = "avh.ckc.warmup.forwarding"
        private val forwarding = Regex(
            """Warm-up record forwarded: sessionId=([^,\s]+), source=(\S+)-(\d+)@(\d+), destination=(\S+)-(\d+)@(\d+)"""
        )

        @Container
        @JvmStatic
        val kafka = KafkaContainer(DockerImageName.parse("apache/kafka-native:3.8.0"))
    }
}
