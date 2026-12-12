package avh.ckc.demo

import avh.ckc.core.ProcessingMode
import avh.ckc.core.metrics.ConsumerMetrics
import avh.ckc.demo.ml.eta.ArmeriaSuspendArcaneEtaModelClient
import avh.ckc.demo.ml.eta.SuspendArcaneEtaModelClient
import avh.ckc.demo.ml.eta.SyncArcaneEtaModelClient
import avh.ckc.demo.ml.flavour.ArmeriaSuspendOrderFlavourModelClient
import avh.ckc.demo.ml.flavour.SuspendOrderFlavourModelClient
import avh.ckc.demo.ml.flavour.SyncOrderFlavourModelClient
import avh.ckc.spring.CkcConsumerProperties
import avh.ckc.spring.CkcConsumerRegistry
import com.linecorp.armeria.client.WebClient
import dev.avh.threadstats.core.ThreadStatsMonitor
import dev.avh.threadstats.micrometer.MicrometerThreadStatsRecorder
import dev.avh.threadstats.spring.ThreadStatsAutoConfiguration
import dev.avh.threadstats.spring.ThreadStatsProperties
import io.micrometer.core.instrument.MeterRegistry
import kotlinx.coroutines.ExecutorCoroutineDispatcher
import org.junit.jupiter.api.Test
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.test.context.ActiveProfiles
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "demo.kafka.enabled=false",
        "SERVER_PORT=0",
        "KAFKA_ENABLED=false",
        "TRAFFIC_WARMUP_ENABLED=false",
        "TELEMETRY_PROCESSING_MODE=AT_LEAST_ONCE_NO_ORDERING",
        "FRESHNESS_FIRST_MAX_RECORD_AGE_SECONDS=0",
        "CKC_TELEMETRY_FRESHNESS_MAX_RECORD_AGE=",
        "spring.autoconfigure.exclude=com.linecorp.armeria.spring.ArmeriaAutoConfiguration," +
                "com.linecorp.armeria.spring.actuate.ArmeriaSpringActuatorAutoConfiguration"
    ]
)
@ActiveProfiles("ckc-spring-boot")
class CkcSpringBootProfileContextTest(
    @Autowired private val applicationContext: ConfigurableApplicationContext,
    @Autowired private val meterRegistry: MeterRegistry,
    @Autowired private val consumerRegistry: CkcConsumerRegistry
) {
    @Test
    fun contextLoads() {
    }

    @Test
    fun `ckc spring boot profile registers configured starter consumers`() {
        assertEquals(
            setOf("order-events", "batch-events", "cauldron-events"),
            consumerRegistry.consumerNames
        )
        consumerRegistry.consumerNames.forEach { consumerName ->
            assertFalse(consumerRegistry.isRunning(consumerName))
        }
        assertFalse(applicationContext.getBean(CkcConsumerProperties::class.java).warmup.enabled)
        assertTrue(meterRegistry.find("demo.ckc.warmup.pending").gauges().isEmpty())
    }

    @Test
    fun `ckc spring boot profile uses suspend model clients`() {
        assertTrue(applicationContext.getBeansOfType(WebClient::class.java).isNotEmpty())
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
    fun `ckc spring boot profile does not create old ckc worker dispatcher`() {
        assertTrue(applicationContext.getBeansOfType(ExecutorCoroutineDispatcher::class.java).isEmpty())
    }

    @Test
    fun `consumer profile info metric identifies ckc spring boot profile`() {
        val gauge = meterRegistry.find("ckc.demo.consumer.profile.info")
            .tag("consumer_impl", "ckc")
            .tag("profile", "ckc-spring-boot")
            .tag("spring_profile", "ckc-spring-boot")
            .gauge()

        assertNotNull(gauge)
        assertEquals(1.0, gauge.value())
    }

    @Test
    fun `ckc spring boot profile uses custom metrics for audit wrapping`() {
        val ckcProperties = applicationContext.getBean(CkcConsumerProperties::class.java)

        assertEquals(CkcConsumerProperties.MetricsImplementation.CUSTOM, ckcProperties.metrics.implementation)
        assertEquals(
            setOf("orderConsumerMetrics", "batchConsumerMetrics", "cauldronConsumerMetrics"),
            applicationContext.getBeansOfType(ConsumerMetrics::class.java).keys
        )
    }

    @Test
    fun `ckc spring boot profile exposes canonical starter defaults`() {
        val ckcProperties = applicationContext.getBean(CkcConsumerProperties::class.java)

        assertEquals(0, ckcProperties.lifecycle.phase)
        assertEquals(Duration.ofSeconds(30), ckcProperties.lifecycle.shutdownTimeout)
        assertTrue(ckcProperties.health.enabled)
        assertTrue(ckcProperties.observability.mdc.enabled)
        assertFalse(ckcProperties.observability.mdc.includeKey)
        assertEquals(128, ckcProperties.observability.mdc.maxKeyLength)
        assertEquals("local", ckcProperties.defaultCluster)
        assertEquals("default", ckcProperties.defaultRetrySchema)
        assertEquals("workers", ckcProperties.defaultProcessingDispatcher)
    }

    @Test
    fun `unordered telemetry starts with the planner settings and no freshness limit`() {
        val telemetry = applicationContext.getBean(CkcConsumerProperties::class.java)
            .consumers.getValue("cauldron-events")
        assertEquals(ProcessingMode.AT_LEAST_ONCE_NO_ORDERING, telemetry.processingMode)
        assertNull(telemetry.freshnessMaxRecordAge)
        assertTrue("cauldron-events" in consumerRegistry.consumerNames)
    }

    @Test
    fun `ckc spring boot profile enables bounded thread stats metrics`() {
        val properties = applicationContext.getBean(ThreadStatsProperties::class.java)

        assertEquals(setOf("threadStatsMonitor"), applicationContext.getBeansOfType(ThreadStatsMonitor::class.java).keys)
        val monitorDefinition = applicationContext.beanFactory.getBeanDefinition("threadStatsMonitor")
        assertEquals(ThreadStatsAutoConfiguration::class.java.name, monitorDefinition.factoryBeanName)
        assertEquals(1, applicationContext.getBeansOfType(MicrometerThreadStatsRecorder::class.java).size)
        assertTrue(properties.isEnabled)
        assertTrue(properties.isNativeThreadsEnabled)
        assertEquals("false", properties.nativeDefaultGroupsEnabled)
        assertTrue(properties.isProcessContextSwitchesEnabled)
        assertTrue(properties.cpuConcentration.isEnabled)
        assertEquals(listOf("0.5", "0.9", "0.99"), properties.cpuConcentration.thresholds)
        assertTrue(properties.metrics.isEnabled)
        assertTrue(properties.metrics.isCategoryOrderPrefixEnabled)
        assertEquals(Duration.ofSeconds(15), properties.samplingInterval)
        assertEquals("other", properties.fallbackCategory)
        assertEquals("other", properties.fallbackGroup)
    }
}
