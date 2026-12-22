package avh.ckc.demo

import avh.ckc.core.ProcessingMode
import avh.ckc.demo.config.DemoApplicationProperties
import avh.ckc.demo.consumer.springkafka.SpringKafkaProfileConfiguration
import avh.ckc.demo.ml.eta.SuspendArcaneEtaModelClient
import avh.ckc.demo.ml.eta.SyncArcaneEtaModelClient
import avh.ckc.demo.ml.flavour.SuspendOrderFlavourModelClient
import avh.ckc.demo.ml.flavour.SyncOrderFlavourModelClient
import io.micrometer.core.instrument.MeterRegistry
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ApplicationContext
import org.springframework.kafka.core.ConsumerFactory
import org.springframework.kafka.core.DefaultKafkaConsumerFactory
import org.springframework.kafka.core.MicrometerConsumerListener
import org.springframework.kafka.listener.ContainerProperties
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
        "ORDER_PROCESSING_MODE=AT_LEAST_ONCE_PARTITION_ORDERING",
        "BATCH_PROCESSING_MODE=AT_LEAST_ONCE_PARTITION_ORDERING",
        "TELEMETRY_PROCESSING_MODE=FRESHNESS_FIRST_DROP_OLDEST",
        "SERVER_PORT=0",
        "spring.autoconfigure.exclude=com.linecorp.armeria.spring.ArmeriaAutoConfiguration," +
                "com.linecorp.armeria.spring.actuate.ArmeriaSpringActuatorAutoConfiguration"
    ]
)
@ActiveProfiles("spring-kafka")
class SpringKafkaProfileContextTest(
    @Autowired private val applicationContext: ApplicationContext,
    @Autowired private val meterRegistry: MeterRegistry
) {
    @Test
    fun contextLoads() {
    }

    @Test
    fun `spring kafka profile creates only sync model clients`() {
        assertFalse(applicationContext.getBeansOfType(SuspendArcaneEtaModelClient::class.java).isNotEmpty())
        assertFalse(applicationContext.getBeansOfType(SuspendOrderFlavourModelClient::class.java).isNotEmpty())
        assertTrue(applicationContext.getBeansOfType(SyncArcaneEtaModelClient::class.java).isNotEmpty())
        assertTrue(applicationContext.getBeansOfType(SyncOrderFlavourModelClient::class.java).isNotEmpty())
    }

    @Test
    fun `consumer profile info metric identifies spring kafka implementation`() {
        val gauge = meterRegistry.find("ckc.demo.consumer.profile.info")
            .tag("consumer_impl", "spring_kafka")
            .tag("profile", "spring-kafka")
            .tag("spring_profile", "spring-kafka")
            .gauge()

        assertNotNull(gauge)
        assertEquals(1.0, gauge.value())
    }

    @Test
    fun `lifecycle listeners commit after each poll by default`() {
        val properties = applicationContext.getBean(DemoApplicationProperties::class.java)
        val configuration = SpringKafkaProfileConfiguration()
        val order = configuration.orderOrderConsumerFactory(properties, meterRegistry)
        val batch = configuration.batchOrderConsumerFactory(properties, meterRegistry)
        val telemetry = configuration.cauldronTelemetryConsumerFactory(properties, meterRegistry)
        assertEquals(false, order.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(false, batch.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(true, telemetry.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(
            ContainerProperties.AckMode.BATCH,
            configuration.orderLifecycleListenerContainerFactory(order, properties).containerProperties.ackMode
        )
        assertEquals(
            ContainerProperties.AckMode.BATCH,
            configuration.batchLifecycleListenerContainerFactory(batch, properties).containerProperties.ackMode
        )
    }

    @Test
    fun `spring kafka lifecycle listeners support time based offset commits`() {
        val properties = DemoApplicationProperties().apply {
            consumers.kafkaClientMetricsEnabled = true
            kafka.consumer.springLifecycleAckMode = DemoApplicationProperties.SpringLifecycleAckMode.TIME
            kafka.consumer.commitIntervalMs = 1_234
            kafka.consumer.fetchMinBytes = 8_192
            consumers.order.processingMode = ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING
            consumers.order.groupId = "ckc-demo-order"
            consumers.order.kafka.fetchMinBytes = 4_096
            consumers.order.kafka.fetchMaxBytes = 16 * 1024 * 1024
            consumers.batch.processingMode = ProcessingMode.AT_LEAST_ONCE_PARTITION_ORDERING
            consumers.batch.groupId = "ckc-demo-batch"
        }
        val configuration = SpringKafkaProfileConfiguration()

        val orderConsumerFactory = configuration.orderOrderConsumerFactory(properties, meterRegistry)
        val orderContainerFactory = configuration.orderLifecycleListenerContainerFactory(orderConsumerFactory, properties)
        val batchConsumerFactory = configuration.batchOrderConsumerFactory(properties, meterRegistry)
        val batchContainerFactory = configuration.batchLifecycleListenerContainerFactory(batchConsumerFactory, properties)
        val telemetryConsumerFactory = configuration.cauldronTelemetryConsumerFactory(properties, meterRegistry)
        val telemetryContainerFactory = configuration.cauldronTelemetryListenerContainerFactory(telemetryConsumerFactory, properties)

        assertEquals(ContainerProperties.AckMode.TIME, orderContainerFactory.containerProperties.ackMode)
        assertEquals(1_234, orderContainerFactory.containerProperties.ackTime)
        assertEquals(ContainerProperties.AckMode.TIME, batchContainerFactory.containerProperties.ackMode)
        assertEquals(1_234, batchContainerFactory.containerProperties.ackTime)
        assertEquals(false, orderConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(false, batchConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals(true, telemetryConsumerFactory.config()[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG])
        assertEquals("ckc-demo-order", orderConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals("ckc-demo-batch", batchConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals("ckc-demo", telemetryConsumerFactory.config()[ConsumerConfig.GROUP_ID_CONFIG])
        assertEquals(4_096, orderConsumerFactory.config()[ConsumerConfig.FETCH_MIN_BYTES_CONFIG])
        assertEquals(16 * 1024 * 1024, orderConsumerFactory.config()[ConsumerConfig.FETCH_MAX_BYTES_CONFIG])
        assertEquals(8_192, batchConsumerFactory.config()[ConsumerConfig.FETCH_MIN_BYTES_CONFIG])
        assertEquals(8_192, telemetryConsumerFactory.config()[ConsumerConfig.FETCH_MIN_BYTES_CONFIG])
        assertEquals(1_234, telemetryConsumerFactory.config()[ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG])
        assertKafkaClientMetrics(orderConsumerFactory, "order_events")
        assertKafkaClientMetrics(batchConsumerFactory, "batch_events")
        assertKafkaClientMetrics(telemetryConsumerFactory, "cauldron_events")
        assertFalse(orderContainerFactory.containerProperties.isMicrometerEnabled)
        assertFalse(batchContainerFactory.containerProperties.isMicrometerEnabled)
        assertFalse(telemetryContainerFactory.containerProperties.isMicrometerEnabled)
        assertProcessingRecovery(orderContainerFactory)
        assertProcessingRecovery(batchContainerFactory)
        assertProcessingRecovery(telemetryContainerFactory)
    }

    private fun ConsumerFactory<*, *>.config(): Map<String, Any> =
        (this as DefaultKafkaConsumerFactory<*, *>).configurationProperties

    private fun assertProcessingRecovery(factory: Any) {
        val errorHandler = ReflectionTestUtils.getField(factory, "commonErrorHandler")

        assertIs<DefaultErrorHandler>(errorHandler)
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
