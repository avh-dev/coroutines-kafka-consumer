package avh.ckc.demo

import com.fasterxml.jackson.databind.ObjectMapper
import com.linecorp.armeria.client.WebClient
import com.linecorp.armeria.server.Server
import dev.avh.threadstats.core.ControlledThreadStats
import dev.avh.threadstats.core.CpuConcentrationSettings
import dev.avh.threadstats.core.ThreadStatsMonitor
import dev.avh.threadstats.core.grouping.ThreadNameClassifier
import dev.avh.threadstats.micrometer.MicrometerThreadStatsRecorder
import dev.avh.threadstats.spring.ThreadStatsProperties
import org.junit.jupiter.api.Test
import org.springframework.boot.actuate.health.Health
import org.springframework.boot.actuate.health.HealthIndicator
import org.springframework.boot.builder.SpringApplicationBuilder
import org.springframework.boot.test.context.TestConfiguration
import org.springframework.context.ConfigurableApplicationContext
import org.springframework.context.annotation.Bean
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class ThreadStatsReadinessHttpTest {
    @Test
    fun `adaptive readiness is disabled by default`() {
        startDemo("ckc").use { context ->
            val http = ActuatorClient(context)
            http.assertHealth(200)
            assertEquals(Duration.ofSeconds(15), context.getBean(ThreadStatsProperties::class.java).samplingInterval)
            assertFalse(http.readinessDetails().has("threadStatsReadiness"))
        }
    }

    @Test
    fun `Spring Kafka starts observation automatically with metrics disabled`() {
        startDemo(
            "spring-kafka",
            "--THREAD_STATS_READINESS_ENABLED=true",
            "--THREAD_STATS_READINESS_START_AFTER=0s",
            "--THREAD_STATS_METRICS_ENABLED=false",
            "--thread-stats.sampling-interval=1h",
        ).use { context ->
            val http = ActuatorClient(context)
            http.assertHealth(503, "OBSERVING")
            assertEquals(200, http.get("/actuator/threadstats").first)
            assertEquals(200, http.get("/actuator/threadstats/json").first)
            val (status, metrics) = http.get("/actuator/prometheus")
            assertEquals(200, status)
            assertFalse(metrics.lineSequence().any { it.startsWith("thread_stats_") })
            assertTrue(context.getBeansOfType(MicrometerThreadStatsRecorder::class.java).isEmpty())
        }
    }

    @Test
    fun `disabling Thread Stats leaves standard probes available`() {
        startDemo(
            "ckc",
            "--THREAD_STATS_ENABLED=false",
            "--THREAD_STATS_READINESS_ENABLED=true",
        ).use { context ->
            val http = ActuatorClient(context)
            http.assertHealth(200)
            assertFalse(http.readinessDetails().has("threadStatsReadiness"))
            assertEquals(404, http.get("/actuator/threadstats").first)
            assertEquals(404, http.get("/actuator/threadstats/json").first)
            assertTrue(context.getBeansOfType(ThreadStatsMonitor::class.java).isEmpty())
        }
    }

    @Test
    fun `CKC exposes diagnostics during warmup and retains other readiness checks when ready`() {
        startControlledDemo().use { context ->
            val http = ActuatorClient(context)
            val stats = context.getBean(ControlledThreadStats::class.java)
            http.assertHealth(503, "INITIAL_DELAY")

            stats.advance(Duration.ofMillis(100))
            stats.sample()
            stats.advance(Duration.ofMillis(100))
            stats.sample()
            http.assertHealth(503, "OBSERVING")

            val (jsonStatus, json) = http.get("/actuator/threadstats/json")
            assertEquals(200, jsonStatus)
            val jsonReport = ObjectMapper().readTree(json)
            assertTrue(jsonReport.isObject, json)
            val groups = jsonReport["groups"].associate { it["name"].asText() to it["category"].asText() }
            assertEquals("jit", groups["native-jit"])
            assertEquals("gc", groups["native-gc"])

            val (textStatus, report) = http.get("/actuator/threadstats")
            assertEquals(200, textStatus)
            assertTrue("NATIVE-JIT" in report)
            assertTrue("NATIVE-GC" in report)

            val (metricsStatus, metrics) = http.get("/actuator/prometheus")
            assertEquals(200, metricsStatus)
            assertTrue(metrics.lineSequence().any {
                it.startsWith("thread_stats_cpu_seconds_total{") && "category=\"6. jit\"" in it && "group=\"native-jit\"" in it
            }, metrics)
            assertTrue(metrics.lineSequence().any {
                it.startsWith("thread_stats_cpu_seconds_total{") && "category=\"7. gc\"" in it && "group=\"native-gc\"" in it
            }, metrics)
            assertTrue(metrics.lineSequence().any {
                it.startsWith("thread_stats_group_cpu_concentration_threads{") && "threshold=\"0.9\"" in it
            }, metrics)
            assertTrue(metrics.lineSequence().any {
                it.startsWith("thread_stats_category_cpu_concentration_threads{") && "threshold=\"0.9\"" in it
            }, metrics)

            stats.advance(Duration.ofMillis(100))
            stats.sample()
            http.assertHealth(200, "READY")
            context.getBean(AdditionalReadiness::class.java).ready.set(false)
            assertEquals(503, http.get("/actuator/health/readiness").first)
            assertEquals("OUT_OF_SERVICE", http.readinessDetails()["additionalReadiness"]["status"].asText())
            assertEquals(200, http.get("/actuator/health/liveness").first)
        }
    }

    @Test
    fun `timeout opens readiness without compiler evidence`() {
        startControlledDemo().use { context ->
            val http = ActuatorClient(context)
            val stats = context.getBean(ControlledThreadStats::class.java)
            http.assertHealth(503, "INITIAL_DELAY")
            stats.advance(Duration.ofSeconds(1))
            http.assertHealth(200, "TIMED_OUT")
        }
    }

    private fun startControlledDemo() = startDemo(
        "ckc",
        "--THREAD_STATS_READINESS_ENABLED=true",
        "--THREAD_STATS_READINESS_START_AFTER=100ms",
        "--THREAD_STATS_READINESS_WINDOW=200ms",
        "--THREAD_STATS_READINESS_TIMEOUT=1s",
        "--management.endpoint.health.group.readiness.include=readinessState,additionalReadiness",
        configuration = ControlledStatsConfiguration::class.java,
    )

    private fun startDemo(
        profile: String,
        vararg options: String,
        configuration: Class<*>? = null,
    ): ConfigurableApplicationContext {
        val builder = SpringApplicationBuilder(DemoApplication::class.java).profiles(profile)
        configuration?.let { builder.sources(it) }
        return builder.run(
            "--SERVER_PORT=0",
            // Bind Actuator to the default virtual host when using an ephemeral port.
            "--armeria.internal-services.include=",
            "--armeria.graceful-shutdown-quiet-period-millis=0",
            "--armeria.graceful-shutdown-timeout-millis=0",
            "--demo.kafka.enabled=false",
            "--demo.audit.enabled=false",
            "--management.health.redis.enabled=false",
            "--management.endpoint.health.group.readiness.show-details=always",
            "--logging.level.org.springframework.context.support=INFO",
            *options,
        )
    }

    private class ActuatorClient(context: ConfigurableApplicationContext) {
        private val client = WebClient.of("http://127.0.0.1:${context.getBean(Server::class.java).activeLocalPort()}")
        private val mapper = ObjectMapper()

        fun get(path: String): Pair<Int, String> {
            val response = client.get(path).aggregate().join()
            return response.status().code() to response.contentUtf8()
        }

        fun readinessDetails() = mapper.readTree(get("/actuator/health/readiness").second).path("components")

        fun assertHealth(readiness: Int, state: String? = null) {
            val (status, body) = get("/actuator/health/readiness")
            assertEquals(readiness, status, body)
            if (state != null) {
                val contributor = mapper.readTree(body).path("components").path("threadStatsReadiness")
                assertEquals(state, contributor.path("details").path("status").asText(), body)
            }
            assertEquals(200, get("/actuator/health/liveness").first)
            assertEquals(200, get("/actuator/health").first)
        }
    }

    @TestConfiguration(proxyBeanMethods = false)
    class ControlledStatsConfiguration {
        @Bean
        fun controlledThreadStats(properties: ThreadStatsProperties, classifier: ThreadNameClassifier): ControlledThreadStats {
            val readiness = properties.readiness
            val concentration = properties.cpuConcentration
            return ControlledThreadStats(
                ThreadStatsMonitor.builder()
                    .threadNameClassifier(classifier)
                    .cpuConcentration(CpuConcentrationSettings(concentration.isEnabled, concentration.thresholds))
                    .readinessEnabled(readiness.isEnabled)
                    .readinessStartAfter(readiness.startAfter)
                    .readinessWindow(readiness.window)
                    .readinessTimeout(readiness.timeout),
            )
        }

        @Bean(initMethod = "startReadinessMonitoring", destroyMethod = "close")
        fun controlledMonitor(stats: ControlledThreadStats, recorder: MicrometerThreadStatsRecorder): ThreadStatsMonitor =
            stats.monitor.also { it.addReportListener(recorder::record) }

        @Bean
        fun additionalReadinessHealthIndicator() = AdditionalReadiness()
    }

    class AdditionalReadiness : HealthIndicator {
        val ready = AtomicBoolean(true)

        override fun health(): Health =
            if (ready.get()) Health.up().build() else Health.outOfService().build()
    }
}
