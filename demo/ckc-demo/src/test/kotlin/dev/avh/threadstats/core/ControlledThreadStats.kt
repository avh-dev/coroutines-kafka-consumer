package dev.avh.threadstats.core

import dev.avh.threadstats.core.internal.model.ThreadSample
import dev.avh.threadstats.core.internal.model.ThreadStatsSnapshot
import dev.avh.threadstats.core.model.ThreadMeasurementCapabilities
import dev.avh.threadstats.core.model.ThreadOrigin.JAVA
import dev.avh.threadstats.core.model.ThreadOrigin.JVM_NATIVE
import java.time.Duration
import java.time.Instant
import java.util.OptionalLong
import java.util.concurrent.atomic.AtomicLong

// Use the monitor's package-private sampling seam to control CPU evidence and time.
class ControlledThreadStats(builder: ThreadStatsMonitor.Builder) {
    private val nanos = AtomicLong()
    val monitor = ThreadStatsMonitor(builder, ::snapshot, nanos::get)

    fun advance(duration: Duration) {
        nanos.addAndGet(duration.toNanos())
    }

    fun sample() {
        monitor.sampleReport()
    }

    private fun snapshot(): ThreadStatsSnapshot {
        val time = nanos.get()
        val absent = OptionalLong.empty()
        return ThreadStatsSnapshot(
            Instant.EPOCH.plusNanos(time),
            time,
            ThreadMeasurementCapabilities(true, true, false, false, true, true),
            listOf(
                ThreadSample(JVM_NATIVE, 1, "C2 CompilerThre", Thread.State.RUNNABLE, OptionalLong.of(time / 10), absent, absent),
                ThreadSample(JVM_NATIVE, 2, "GC Thread#0", Thread.State.RUNNABLE, OptionalLong.of(time / 5), absent, absent),
                ThreadSample(JAVA, 3, "ckc-worker-1", Thread.State.RUNNABLE, OptionalLong.of(time / 2), absent, absent),
            ),
        )
    }
}
