package avh.ckc.demo

import avh.ckc.demo.model.Batch
import avh.ckc.demo.model.Order
import avh.ckc.demo.repository.SyncBrewingStateRepository
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.linecorp.armeria.client.WebClient
import com.linecorp.armeria.common.HttpStatus
import com.linecorp.armeria.server.Server
import com.linecorp.armeria.spring.InternalServices
import dev.avh.threadstats.core.ThreadStatsMonitor
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.Test
import org.mockito.BDDMockito.given
import org.springframework.boot.actuate.endpoint.web.WebEndpointsSupplier
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability
import org.springframework.test.annotation.DirtiesContext
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.bean.override.mockito.MockitoBean
import kotlin.test.assertEquals
import kotlin.test.assertTrue

@SpringBootTest(
    properties = [
        "demo.kafka.enabled=false",
        "SERVER_PORT=0",
        "thread-stats.sampling-interval=500ms"
    ]
)
@AutoConfigureObservability
@ActiveProfiles("api")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrderHttpServiceTest {
    @Autowired
    private lateinit var server: Server

    @Autowired
    private lateinit var internalServices: InternalServices

    @Autowired
    private lateinit var webEndpointsSupplier: WebEndpointsSupplier

    @Autowired
    private lateinit var threadStatsMonitor: ThreadStatsMonitor

    private val objectMapper = jacksonObjectMapper()

    @MockitoBean
    private lateinit var brewingStateRepository: SyncBrewingStateRepository

    @Test
    fun `returns order with batch details`() {
        given(brewingStateRepository.findOrder("ord-7421")).willReturn(
            Order(
                orderId = "ord-7421",
                batchId = "batch-11",
                potionId = "healing-elixir",
                recipeId = "healing-elixir-v2",
                customerId = "guild-17",
                status = "BATCH_ASSIGNED",
                updatedAt = "2026-03-26T09:10:11Z"
            )
        )
        given(brewingStateRepository.findBatch("batch-11")).willReturn(
            Batch(
                batchId = "batch-11",
                recipeId = "healing-elixir-v2",
                potionId = "healing-elixir",
                cauldronId = "cauldron-3",
                status = "BREWING",
                orderIds = listOf("ord-7421", "ord-7422"),
                updatedAt = "2026-03-26T09:10:11Z"
            )
        )

        val response = webClient().get("/api/orders/ord-7421").aggregate().join()
        val json = objectMapper.readTree(response.contentUtf8())

        assertEquals(HttpStatus.OK, response.status())
        assertEquals("ord-7421", json.at("/order/orderId").textValue())
        assertEquals("BATCH_ASSIGNED", json.at("/order/status").textValue())
        assertEquals("batch-11", json.at("/batch/batchId").textValue())
        assertEquals("ord-7422", json.at("/batch/orderIds/1").textValue())
    }

    @Test
    fun `returns not found for missing order`() {
        given(brewingStateRepository.findOrder("missing")).willReturn(null)

        val response = webClient().get("/api/orders/missing").aggregate().join()

        assertEquals(HttpStatus.NOT_FOUND, response.status())
    }

    @Test
    fun `serves actuator health and prometheus endpoints`() {
        val endpointIds = webEndpointsSupplier.endpoints.map { it.endpointId.toString() }.toSet()
        assertTrue(endpointIds.contains("health"))
        assertTrue(endpointIds.contains("prometheus"))

        val client = actuatorClient()
        assertTrue(client.get("/actuator/health").aggregate().join().status() != HttpStatus.NOT_FOUND)
        val prometheusResponse = client.get("/actuator/prometheus").aggregate().join()
        assertEquals(HttpStatus.OK, prometheusResponse.status())
        assertTrue(prometheusResponse.contentUtf8().contains("jvm_threads_live_threads"))
    }

    @Test
    fun `serves the same grouped interval in thread stats reports and Prometheus gauges`() {
        assertTrue(webEndpointsSupplier.endpoints.any { it.endpointId.toString() == "threadstats" })

        // Stop after the recorder has processed the next report so all requests read the same interval.
        val recorded = CountDownLatch(1)
        threadStatsMonitor.addReportListener {
            threadStatsMonitor.stop()
            recorded.countDown()
        }
        assertTrue(recorded.await(5, TimeUnit.SECONDS), "Thread Stats did not publish an interval")

        val client = actuatorClient()
        val textResponse = client.get("/actuator/threadstats").aggregate().join()
        assertEquals(HttpStatus.OK, textResponse.status())
        assertTrue("Category CPU concentration (threads)" in textResponse.contentUtf8())

        val jsonResponse = client.get("/actuator/threadstats/json").aggregate().join()
        assertEquals(HttpStatus.OK, jsonResponse.status())
        val json = parseThreadStatsJson(jsonResponse.contentUtf8())
        assertTrue(json.path("durationNanos").longValue() > 0L)
        val capabilities = json.path("capabilities")
        assertTrue(capabilities.isObject)
        val groups = json.path("groups")
        assertTrue(groups.isArray && !groups.isEmpty)

        val categories = listOf("business", "kafka", "redis-client", "http-client", "audit", "jit", "gc", "other")
        val prometheusResponse = client.get("/actuator/prometheus").aggregate().join()
        assertEquals(HttpStatus.OK, prometheusResponse.status())
        val metrics = prometheusResponse.contentUtf8().lines()
        val thresholds = setOf("0.5", "0.9", "0.99")
        val nativeGroups = groups.filter { it.path("name").asText().startsWith("native-") }
        if (capabilities.path("nativeThreadDiscoveryEnabled").asBoolean()) {
            assertTrue(nativeGroups.isNotEmpty())
        }
        if (nativeGroups.none { it.path("name").asText() == "native-gc" }) {
            // A previously registered gauge remains at zero when the group disappears.
            val gcSamples = metrics.filter { it.startsWith("thread_stats_threads{") && "group=\"native-gc\"" in it }
            for (sample in gcSamples) {
                assertEquals(0.0, sample.substringAfter("} ").toDouble(), sample)
            }
        }
        for (group in groups) {
            val name = group.path("name").asText()
            val category = group.path("category").asText()
            when (name) {
                "c1", "c2", "other-compiler" -> assertEquals("jit", category)
                "native-gc" -> assertEquals("gc", category)
                "native-vm", "native-service", "native-other" -> assertEquals("other", category)
            }
            assertTrue(category in categories, category)
            val tags = mapOf("category" to "${categories.indexOf(category) + 1}. $category", "group" to name)
            assertEquals(
                group.path("threadCount").doubleValue(),
                metricValue(metrics, "thread_stats_threads", tags),
            )
            val groupConcentration = group.path("cpuConcentration")
            assertEquals(thresholds, groupConcentration.fieldNames().asSequence().toSet(), name)
            for (threshold in thresholds) {
                assertEquals(
                    groupConcentration.path(threshold).asDouble(Double.NaN),
                    metricValue(metrics, "thread_stats_group_cpu_concentration_threads", tags + ("threshold" to threshold)),
                )
            }
        }

        val categoryConcentration = json.path("categoryCpuConcentration")
        assertEquals(groups.map { it.path("category").asText() }.toSet(), categoryConcentration.fieldNames().asSequence().toSet())
        for ((category, readings) in categoryConcentration.properties()) {
            assertEquals(thresholds, readings.fieldNames().asSequence().toSet(), category)
            for (threshold in thresholds) {
                val tags = mapOf("category" to "${categories.indexOf(category) + 1}. $category", "threshold" to threshold)
                assertEquals(
                    readings.path(threshold).asDouble(Double.NaN),
                    metricValue(metrics, "thread_stats_category_cpu_concentration_threads", tags),
                )
            }
        }

        assertTrue(metrics.any { it.startsWith("thread_stats_cpu_usage_ratio{") })
        assertTrue(metrics.any { it.startsWith("thread_stats_cpu_seconds_total{") })
        assertTrue(metrics.any { it.startsWith("thread_stats_allocated_bytes_total{") })
        assertTrue(metrics.any { it.startsWith("thread_stats_thread_state_threads{") })
        if (json.at("/contextSwitches/voluntary").isIntegralNumber) {
            assertTrue(metrics.any { it.startsWith("thread_stats_context_switches_total{") && "type=\"voluntary\"" in it })
        }
        if (json.at("/contextSwitches/involuntary").isIntegralNumber) {
            assertTrue(metrics.any { it.startsWith("thread_stats_context_switches_total{") && "type=\"involuntary\"" in it })
        }
    }

    private fun webClient(): WebClient =
        WebClient.of("http://127.0.0.1:${server.activeLocalPort()}")

    private fun actuatorClient(): WebClient {
        val port = requireNotNull(internalServices.internalServicePort()).port
        return WebClient.builder("http://127.0.0.1:$port").followRedirects().build()
    }

    private fun metricValue(metrics: List<String>, name: String, labels: Map<String, String>): Double {
        val labelPattern = Regex("""(\w+)="([^"]*)"""")
        val samples = metrics.filter { line ->
            line.startsWith("$name{") &&
                labelPattern.findAll(line.substringBefore('}')).associate { it.groupValues[1] to it.groupValues[2] } == labels
        }
        assertEquals(1, samples.size, "$name $labels")
        return samples.single().substringAfter("} ").toDouble()
    }

    private fun parseThreadStatsJson(response: String): JsonNode {
        val json = objectMapper.readTree(response)
        // Armeria may JSON-encode the actuator's String response one additional time.
        return if (json.isTextual) objectMapper.readTree(json.textValue()) else json
    }
}
