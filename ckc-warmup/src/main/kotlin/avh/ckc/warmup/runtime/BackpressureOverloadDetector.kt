package avh.ckc.warmup.runtime

import avh.ckc.core.extension.ConsumerBackpressureObserver
import kotlin.time.ComparableTimeMark
import kotlin.time.Duration
import kotlin.time.TimeSource
import kotlinx.coroutines.channels.Channel
import org.apache.kafka.common.TopicPartition

/** Tracks pauses independently across the main runtime's poll loops. */
internal class BackpressureOverloadDetector(
    private val startupGrace: Duration,
    private val pauseHold: Duration,
    private val clock: TimeSource.WithComparableMarks = TimeSource.Monotonic,
    private val epochMillis: () -> Long = System::currentTimeMillis
) : ConsumerBackpressureObserver {
    data class Signal(val firstPauseAtMillis: Long, val detectedAtMillis: Long)
    data class State(val signal: Signal?, val nextCheck: Duration)

    private data class Pause(val time: ComparableTimeMark, val epochMillis: Long)
    private data class PausedPartition(val first: Pause, val latest: ComparableTimeMark)

    private val paused = mutableMapOf<Pair<Int, TopicPartition>, PausedPartition>()
    private var startupEnds: ComparableTimeMark? = null
    private var holdEnds: ComparableTimeMark? = null
    private var signal: Signal? = null
    private val changed = Channel<Unit>(Channel.CONFLATED)

    @Synchronized
    override fun onFirstAssignment() {
        if (startupEnds == null) {
            startupEnds = clock.markNow() + startupGrace
            changed.trySend(Unit)
        }
    }

    @Synchronized
    override fun onPaused(pollLoopId: Int, partitions: Set<TopicPartition>) {
        val now = clock.markNow()
        val epoch = epochMillis()
        advance(now, epoch)
        val pause = Pause(now, epoch)
        partitions.forEach { partition ->
            val key = pollLoopId to partition
            paused[key] = PausedPartition(paused[key]?.first ?: pause, now)
        }
        if (startupEnds?.let { now >= it } == true) accountPause(pause, epoch)
        changed.trySend(Unit)
    }

    @Synchronized
    override fun onResumed(pollLoopId: Int, partitions: Set<TopicPartition>) {
        advance(clock.markNow(), epochMillis())
        partitions.forEach { paused.remove(pollLoopId to it) }
        changed.trySend(Unit)
    }

    @Synchronized
    fun state(): State {
        val now = clock.markNow()
        val epoch = epochMillis()
        advance(now, epoch)
        val nextCheck = when {
            paused.isNotEmpty() -> startupEnds?.minus(now)?.takeIf { it.isPositive() }
            signal != null -> holdEnds?.minus(now)
            else -> null
        }
        return State(signal, nextCheck ?: Duration.INFINITE)
    }

    suspend fun awaitChange() {
        changed.receive()
    }

    private fun advance(now: ComparableTimeMark, epoch: Long) {
        val startup = startupEnds ?: return
        if (now < startup) return
        if (signal == null && paused.isNotEmpty()) {
            // A pause that outlasted startup qualifies at the boundary, using its original pause time.
            val first = paused.values.minBy { it.first.time }.first
            val last = paused.values.maxOf { it.latest }
            accountPause(first, (epoch - (now - startup).inWholeMilliseconds).coerceAtLeast(first.epochMillis))
            holdEnds = last + pauseHold
        }
        if (paused.isEmpty() && holdEnds?.let { now >= it } == true) {
            signal = null
            holdEnds = null
        }
    }

    private fun accountPause(pause: Pause, detectedAtMillis: Long) {
        if (signal == null) {
            signal = Signal(pause.epochMillis, detectedAtMillis)
        }
        holdEnds = pause.time + pauseHold
    }
}
