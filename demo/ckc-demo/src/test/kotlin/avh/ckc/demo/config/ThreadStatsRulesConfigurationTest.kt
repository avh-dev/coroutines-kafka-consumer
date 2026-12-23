package avh.ckc.demo.config

import dev.avh.threadstats.core.ThreadStatsMonitor
import dev.avh.threadstats.core.grouping.ThreadGroupClassification
import dev.avh.threadstats.core.grouping.ThreadNameClassifier
import dev.avh.threadstats.core.model.ThreadOrigin.JVM_NATIVE
import dev.avh.threadstats.micrometer.MicrometerThreadStatsRecorder
import dev.avh.threadstats.spring.ThreadStatsAutoConfiguration
import dev.avh.threadstats.spring.ThreadStatsEndpoint
import io.micrometer.core.instrument.MeterRegistry
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import org.springframework.boot.autoconfigure.AutoConfigurations
import org.springframework.boot.env.YamlPropertySourceLoader
import org.springframework.boot.test.context.runner.ApplicationContextRunner
import org.springframework.core.io.ClassPathResource
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ThreadStatsRulesConfigurationTest {
    private val contextRunner = ApplicationContextRunner()
        .withConfiguration(AutoConfigurations.of(ThreadStatsAutoConfiguration::class.java))
        .withBean(MeterRegistry::class.java, { SimpleMeterRegistry() })
        .withInitializer { context ->
            val config = ClassPathResource("application.yml")
            YamlPropertySourceLoader().load("demo", config).forEach {
                context.environment.propertySources.addLast(it)
            }
        }

    @Test
    fun `application YAML classifies Java threads in category order`() {
        contextRunner.run { context ->
            val classifier = context.getBean(ThreadNameClassifier::class.java)
            val rules = mapOf(
                ThreadGroupClassification("business", 1, "ckc-worker") to
                    listOf("ckc-worker-1", "ckc-sync-worker-1", "ckc-spring-boot-worker-1"),
                ThreadGroupClassification("business", 1, "demo-virtual-worker") to listOf("demo-processing-virtual-1"),
                ThreadGroupClassification("business", 1, "virtual-thread-runtime") to
                    listOf("ForkJoinPool-1-worker-1", "VirtualThread-unparker"),
                ThreadGroupClassification("business", 1, "spring-kafka-worker") to listOf("spring-kafka-coroutines-naive-worker-1"),
                ThreadGroupClassification("business", 1, "spring-kafka-thread-pool-worker") to listOf("spring-kafka-thread-pool-1"),
                ThreadGroupClassification("business", 1, "spring-kafka-virtual-worker") to listOf("spring-kafka-virtual-thread-pool-1"),
                ThreadGroupClassification("business", 1, "confluent-parallel") to listOf("confluent-parallel-1"),
                ThreadGroupClassification("business", 1, "confluent-parallel-worker") to listOf("pc-reactor-worker-1"),
                ThreadGroupClassification("kafka", 2, "ckc-poll") to listOf("kafka-poll-1"),
                ThreadGroupClassification("kafka", 2, "spring-kafka-consumer") to listOf(
                    "spring-kafka-consumer-order-lifecycle-1",
                    "spring-kafka-consumer-batch-lifecycle-1",
                    "spring-kafka-consumer-cauldron-telemetry-1",
                ),
                ThreadGroupClassification("kafka", 2, "kafka-client") to
                    listOf("pc-broker-poll", "pc-control", "pc-pool-1", "micrometer-kafka-metrics", "kafka-client-1"),
                ThreadGroupClassification("redis-client", 3, "redis-client") to listOf("lettuce-1"),
                ThreadGroupClassification("http-client", 4, "armeria-client") to listOf("armeria-common-worker-1"),
                ThreadGroupClassification("http-client", 4, "jdk-http-client") to listOf("HttpClient-1"),
                ThreadGroupClassification("audit", 5, "audit") to listOf("logback-appender-AUDIT_TCP-1"),
                ThreadGroupClassification("other", 8, "service-executor") to listOf("ckc-warmup-1"),
                ThreadGroupClassification("other", 8, "jvm-fork-join") to listOf("ForkJoinPool.commonPool-worker-1"),
                ThreadGroupClassification("other", 8, "spring-task-scheduler") to listOf("ThreadPoolTaskScheduler-1"),
                ThreadGroupClassification("other", 8, "spring-lifecycle") to listOf("startstop-support-1"),
                ThreadGroupClassification("other", 8, "jvm-system") to listOf("DestroyJavaVM", "Signal Dispatcher"),
            )
            for ((expected, names) in rules) {
                for (name in names) assertEquals(expected, classifier.classify(name), name)
            }
        }
    }

    @Test
    fun `application YAML separates native JIT and GC and keeps native and Java fallback groups distinct`() {
        contextRunner.run { context ->
            val classifier = context.getBean(ThreadNameClassifier::class.java)
            val nativeOther = ThreadGroupClassification("other", 8, "native-other")
            val javaOther = ThreadGroupClassification("other", 8, "other")
            val rules = mapOf(
                ThreadGroupClassification("jit", 6, "c1") to listOf("c1 compilerthre", "C1 CompilerThread0"),
                ThreadGroupClassification("jit", 6, "c2") to listOf("C2 CompilerThre", "C2 CompilerThread0"),
                ThreadGroupClassification("jit", 6, "other-compiler") to
                    listOf("CompilerThre", "CompilerThread0", "JVMCI Compiler"),
                ThreadGroupClassification("gc", 7, "native-gc") to
                    listOf(
                        "GC Thread#0", "g1 Conc#0", "Shenandoah Work", "ZWorker", "ZDriver", "ZDirector", "ZStat",
                        "ZMapper", "ZUnmapper", "C1 Compiler GC Thread", "C2 Compiler GC Thread", "G1 JVMCI",
                    ),
                ThreadGroupClassification("other", 8, "native-vm") to listOf("VM Thread", "VM Periodic Tas"),
                ThreadGroupClassification("other", 8, "native-service") to listOf(
                    "Service Thread", "Monitor Deflati", "Notification Th", "Signal Dispatch",
                    "Attach Listener", "Sweeper thread", "WatcherThread",
                ),
                nativeOther to listOf("unknown", "main", "kafka-poll-1"),
            )
            assertEquals(8, classifier.categoryCount())
            for ((expected, names) in rules) {
                for (name in names) assertEquals(expected, classifier.classify(name, JVM_NATIVE), name)
            }
            for (name in listOf("C1 CompilerThre", "C2 CompilerThre", "JVMCI", "GC Thread#0", "VM Thread", "Service Thread", "unknown")) {
                assertEquals(javaOther, classifier.classify(name), name)
            }
            assertEquals(ThreadGroupClassification("other", 8, "main"), classifier.classify("main"))
        }
    }

    @Test
    fun `disabling thread stats removes the monitor endpoint and metrics`() {
        contextRunner.withPropertyValues("THREAD_STATS_ENABLED=false").run { context ->
            assertTrue(context.getBeansOfType(ThreadStatsMonitor::class.java).isEmpty())
            assertTrue(context.getBeansOfType(ThreadStatsEndpoint::class.java).isEmpty())
            assertTrue(context.getBeansOfType(MicrometerThreadStatsRecorder::class.java).isEmpty())
        }
    }

    @Test
    fun `disabling metrics retains the endpoint and its responses before the first interval`() {
        contextRunner.withPropertyValues(
            "THREAD_STATS_METRICS_ENABLED=false",
            "thread-stats.sampling-interval=1h",
        ).run { context ->
            assertEquals(1, context.getBeansOfType(ThreadStatsMonitor::class.java).size)
            assertTrue(context.getBeansOfType(MicrometerThreadStatsRecorder::class.java).isEmpty())
            assertTrue(context.getBean(MeterRegistry::class.java).meters.isEmpty())

            val endpoint = context.getBean(ThreadStatsEndpoint::class.java)
            val text = endpoint.read(emptyArray())
            assertEquals(200, text.status)
            assertEquals("Thread stats are not available yet.", text.body?.trim())
            val json = endpoint.read(arrayOf("json"))
            assertEquals(200, json.status)
            assertEquals("""{"available":false}""", json.body)
        }
    }
}
