package avh.ckc.demo

import avh.ckc.demo.config.DemoApplicationProperties
import avh.ckc.demo.consumer.DemoProcessingDispatcher
import avh.ckc.demo.consumer.springkafkacoroutinesnaive.SpringKafkaCoroutinesNaiveProfileConfiguration
import avh.ckc.demo.ml.eta.ArmeriaSuspendArcaneEtaModelClient
import avh.ckc.demo.ml.eta.SuspendArcaneEtaModelClient
import avh.ckc.demo.ml.eta.SyncArcaneEtaModelClient
import avh.ckc.demo.ml.flavour.ArmeriaSuspendOrderFlavourModelClient
import avh.ckc.demo.ml.flavour.SuspendOrderFlavourModelClient
import avh.ckc.demo.ml.flavour.SyncOrderFlavourModelClient
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.MicrometerConsumerListener
import org.springframework.kafka.listener.DefaultErrorHandler
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.util.ReflectionTestUtils
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "demo.kafka.enabled=false",
        "TELEMETRY_PROCESSING_MODE=FRESHNESS_FIRST_DROP_OLDEST",
        "SERVER_PORT=0",
        "spring.autoconfigure.exclude=com.linecorp.armeria.spring.ArmeriaAutoConfiguration," +
                "com.linecorp.armeria.spring.actuate.ArmeriaSpringActuatorAutoConfiguration"
    ]
)
@ActiveProfiles("spring-kafka-coroutines-naive")
class SpringKafkaCoroutinesNaiveProfileContextTest(
    @Autowired private val applicationContext: ApplicationContext,
    @Autowired private val meterRegistry: MeterRegistry,
    @Autowired
    @Qualifier("springKafkaCoroutinesNaiveWorkerDispatcher")
    private val workerDispatcher: DemoProcessingDispatcher
) {
    @Test
    fun contextLoads() {
    }

    @Test
    fun `naive profile creates only suspend model clients`() {
        assertIs<ArmeriaSuspendArcaneEtaModelClient>(
            applicationContext.getBean(SuspendArcaneEtaModelClient::class.java)
        )
        assertIs<ArmeriaSuspendOrderFlavourModelClient>(
            applicationContext.getBean(SuspendOrderFlavourModelClient::class.java)
        )
        assertFalse(applicationContext.getBeansOfType(SyncArcaneEtaModelClient::class.java).isNotEmpty())
        assertFalse(applicationContext.getBeansOfType(SyncOrderFlavourModelClient::class.java).isNotEmpty())
    }

    @Test
    fun `consumer profile info metric identifies naive spring kafka coroutine implementation`() {
        val gauge = meterRegistry.find("ckc.demo.consumer.profile.info")
            .tag("consumer_impl", "spring_kafka_coroutines_naive")
            .tag("profile", "spring-kafka-coroutines-naive.fixed.8")
            .tag("spring_profile", "spring-kafka-coroutines-naive")
            .gauge()

        assertNotNull(gauge)
        assertEquals(1.0, gauge.value())
    }

    @Test
    fun `naive profile creates shared named worker dispatcher`() {
        val threadName = runBlocking {
            withContext(workerDispatcher) {
                Thread.currentThread().name
            }
        }

        assertTrue(threadName.startsWith("spring-kafka-coroutines-naive-worker-"))
    }

    @Test
    fun `naive listener factories use batch listener admission and container commits`() {
        val properties = DemoApplicationProperties().apply {
            consumers.kafkaClientMetricsEnabled = true
            kafka.consumer.commitIntervalMs = 1_234
        }
        val configuration = SpringKafkaCoroutinesNaiveProfileConfiguration()

        val orderConsumerFactory = configuration.springKafkaCoroutinesNaiveOrderConsumerFactory(properties, meterRegistry)
        val orderContainerFactory = configuration.springKafkaCoroutinesNaiveOrderListenerContainerFactory(
            orderConsumerFactory,
            properties
        )
        val batchConsumerFactory = configuration.springKafkaCoroutinesNaiveBatchConsumerFactory(properties, meterRegistry)
        val batchContainerFactory = configuration.springKafkaCoroutinesNaiveBatchListenerContainerFactory(
            batchConsumerFactory,
            properties
        )
        val telemetryConsumerFactory = configuration.springKafkaCoroutinesNaiveTelemetryConsumerFactory(properties, meterRegistry)
        val telemetryContainerFactory = configuration.springKafkaCoroutinesNaiveTelemetryListenerContainerFactory(
            telemetryConsumerFactory,
            properties
        )

        assertEquals(true, orderContainerFactory.isBatchListener)
        assertEquals(true, batchContainerFactory.isBatchListener)
        assertEquals(true, telemetryContainerFactory.isBatchListener)
        assertEquals(false, orderConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(false, batchConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(false, telemetryConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals("ckc-demo", orderConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals("ckc-demo", batchConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals("ckc-demo", telemetryConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals(1_234, telemetryConsumerFactory.config()[ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG])
        assertKafkaClientMetrics(orderConsumerFactory, "order_events")
        assertKafkaClientMetrics(batchConsumerFactory, "batch_events")
        assertKafkaClientMetrics(telemetryConsumerFactory, "cauldron_events")
        assertEquals(false, orderContainerFactory.containerProperties.isMicrometerEnabled)
        assertEquals(false, batchContainerFactory.containerProperties.isMicrometerEnabled)
        assertEquals(false, telemetryContainerFactory.containerProperties.isMicrometerEnabled)
        assertNaiveBatchAdmissionRecovery(orderContainerFactory)
        assertNaiveBatchAdmissionRecovery(batchContainerFactory)
        assertNaiveBatchAdmissionRecovery(telemetryContainerFactory)
    }

    private fun ConsumerFactory<*, *>.config(): Map<String, Any> =
        (this as DefaultKafkaConsumerFactory<*, *>).configurationProperties

    private fun assertNaiveBatchAdmissionRecovery(factory: Any) {
        val containerFactory = factory as org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory<*, *>
        val errorHandler = ReflectionTestUtils.getField(containerFactory, "commonErrorHandler")

        assertIs<DefaultErrorHandler>(errorHandler)
        assertEquals(true, errorHandler.isAckAfterHandle)
        assertEquals(true, containerFactory.containerProperties.isStopImmediate)
        assertEquals(5_000L, containerFactory.containerProperties.shutdownTimeout)
    }

    private fun assertKafkaClientMetrics(factory: ConsumerFactory<*, *>, consumerId: String) {
        val listener = (factory as DefaultKafkaConsumerFactory<*, *>).listeners.single()
        assertIs<MicrometerConsumerListener<*, *>>(listener)
        assertEquals(
            listOf(io.micrometer.core.instrument.Tag.of("consumer_id", consumerId)),
            ReflectionTestUtils.getField(listener, "tags")
        )
    }
}
