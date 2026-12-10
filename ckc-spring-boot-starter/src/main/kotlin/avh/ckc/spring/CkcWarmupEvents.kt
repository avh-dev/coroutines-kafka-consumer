package avh.ckc.spring

import avh.ckc.warmup.TrafficWarmupAttemptResult

/** Spring event carrying one recipient attempt result from a named warm-up context. */
data class CkcWarmupAttemptResultEvent(
    val contextName: String,
    val result: TrafficWarmupAttemptResult
)
