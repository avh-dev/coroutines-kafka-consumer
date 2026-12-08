package avh.ckc.demo.config

import dev.avh.threadstats.core.ThreadStatsMonitor
import dev.avh.threadstats.core.format.JsonThreadStatsReportFormatter
import dev.avh.threadstats.core.format.PlainTextThreadStatsReportFormatter
import dev.avh.threadstats.core.grouping.ThreadNameClassifier
import dev.avh.threadstats.core.model.ThreadGroupActivity
import dev.avh.threadstats.core.model.ThreadGroupReport
import dev.avh.threadstats.core.model.ThreadStatsReport
import dev.avh.threadstats.micrometer.MicrometerThreadStatsRecorder
import dev.avh.threadstats.spring.ThreadStatsEndpoint
import dev.avh.threadstats.spring.ThreadStatsProperties
import org.springframework.beans.factory.ObjectProvider
import org.springframework.boot.actuate.endpoint.annotation.ReadOperation
import org.springframework.boot.actuate.endpoint.annotation.Selector
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse
import org.springframework.boot.actuate.endpoint.web.annotation.EndpointWebExtension
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.util.MimeType
import org.springframework.util.MimeTypeUtils

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(prefix = "thread-stats", name = ["enabled"], havingValue = "true", matchIfMissing = true)
internal class ThreadStatsConfiguration {
    @Bean
    fun demoThreadStatsCategories(properties: ThreadStatsProperties, classifier: ThreadNameClassifier) =
        DemoThreadStatsCategories(properties.fallbackCategory, classifier.categoryCount())

    @Bean(initMethod = "start", destroyMethod = "close")
    fun threadStatsMonitor(
        properties: ThreadStatsProperties,
        classifier: ThreadNameClassifier,
        categories: DemoThreadStatsCategories,
        recorder: ObjectProvider<MicrometerThreadStatsRecorder>,
    ): ThreadStatsMonitor {
        val builder = ThreadStatsMonitor.builder()
            .samplingInterval(properties.samplingInterval)
            .includeLinuxNativeThreads(properties.isNativeThreadsEnabled)
            .includeLinuxProcessContextSwitches(properties.isProcessContextSwitchesEnabled)
            .threadNameClassifier(classifier)
        recorder.ifAvailable { metrics ->
            builder.addReportListener { report -> metrics.record(categories.applyTo(report)) }
            builder.addErrorListener(metrics::recordError)
        }
        return builder.build()
    }

    @Bean
    fun demoThreadStatsEndpoint(
        endpoint: ThreadStatsEndpoint,
        monitor: ThreadStatsMonitor,
        categories: DemoThreadStatsCategories,
    ) = DemoThreadStatsEndpoint(endpoint, monitor, categories)
}

internal class DemoThreadStatsCategories(
    private val fallbackCategory: String,
    private val fallbackOrder: Int,
) {
    fun applyTo(report: ThreadStatsReport): ThreadStatsReport = ThreadStatsReport(
        report.startedAt(), report.endedAt(), report.durationNanos(), report.capabilities(), report.contextSwitches(),
        report.groups().map(::reclassify),
    )

    private fun reclassify(group: ThreadGroupReport): ThreadGroupReport {
        val summary = group.summary()
        if (summary.categoryName() != "native") return group

        // The classifier reserves the slot immediately before the fallback for native threads.
        val isJit = summary.groupName() == "native-jit"
        return ThreadGroupReport(
            ThreadGroupActivity(
                if (isJit) "jit" else fallbackCategory,
                if (isJit) summary.categoryOrder() else fallbackOrder,
                summary.groupName(),
                summary.threadCount(),
                summary.threadCountByState(),
                summary.cpuTimeNanos(),
                summary.userTimeNanos(),
                summary.allocatedBytes(),
                summary.cpuUtilization(),
                summary.voluntaryContextSwitches(),
                summary.involuntaryContextSwitches(),
            ),
            group.threads(),
        )
    }
}

@EndpointWebExtension(endpoint = ThreadStatsEndpoint::class)
internal class DemoThreadStatsEndpoint(
    private val endpoint: ThreadStatsEndpoint,
    private val monitor: ThreadStatsMonitor,
    private val categories: DemoThreadStatsCategories,
) {
    private val json = JsonThreadStatsReportFormatter()
    private val text = PlainTextThreadStatsReportFormatter()
    private val textMimeType = MimeType(MimeTypeUtils.TEXT_PLAIN, Charsets.UTF_8)

    @ReadOperation(produces = ["application/json", "text/plain"])
    fun read(@Selector(match = Selector.Match.ALL_REMAINING) path: Array<String>): WebEndpointResponse<String> {
        val report = monitor.lastReport.orElse(null) ?: return endpoint.read(path)
        val format = if (path.isEmpty()) "text" else path.singleOrNull()?.lowercase()
        return when (format) {
            "json" ->
                WebEndpointResponse(json.format(categories.applyTo(report)), 200, MimeTypeUtils.APPLICATION_JSON)
            "text" ->
                WebEndpointResponse(text.format(categories.applyTo(report)), 200, textMimeType)
            else -> endpoint.read(path)
        }
    }
}
