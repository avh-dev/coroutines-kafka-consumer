package avh.ckc.demo.consumer

import avh.ckc.warmup.TrafficWarmupAttemptResult
import io.micrometer.core.instrument.Gauge
import io.micrometer.core.instrument.MeterRegistry
import java.util.UUID

internal fun recordWarmupAttempt(result: TrafficWarmupAttemptResult, meterRegistry: MeterRegistry) {
    val outcome = result.outcome.name.lowercase()
    // One immutable sample per recipient attempt, including attempts that ended before discovery.
    val attempt = result.sessionId ?: UUID.randomUUID().toString()
    Gauge.builder("demo.warmup.recipient.records", result) { (it.processedRecords ?: 0).toDouble() }
        .tags("outcome", outcome, "attempt", attempt)
        .strongReference(true)
        .register(meterRegistry)
    result.durationMillis?.let { durationMillis ->
        Gauge.builder("demo.warmup.recipient.duration.seconds", durationMillis) { it / 1000.0 }
            .tags("outcome", outcome, "attempt", attempt)
            .strongReference(true)
            .register(meterRegistry)
    }
}
