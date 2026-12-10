package avh.ckc.warmup

/** Readiness of the named participant's main Kafka consumer. */
data class TrafficWarmupParticipantSnapshot(
    val participantId: String,
    val mainReady: Boolean
)

/** Metric outcomes for recipient attempts, including attempts that fall back to cold startup. */
enum class TrafficWarmupAttemptOutcome {
    SUCCESS,
    SKIPPED,
    TIMEOUT,
    ERROR
}

/**
 * One terminal result for a recipient attempt. [participantIds] identifies the participants sharing
 * the attempt in the same main consumer group, including those that have yet to start. A session ID
 * is available once discovery starts. Duration measures from warming start until the
 * attempt finishes. The record count is available once the recipient outbox exists and includes
 * successful and failed handler outcomes, excluding policy discards.
 */
data class TrafficWarmupAttemptResult(
    val outcome: TrafficWarmupAttemptOutcome,
    val reasonCode: String?,
    val sessionId: String?,
    val durationMillis: Long?,
    val processedRecords: Long?,
    val participantIds: Set<String>
)
