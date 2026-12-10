package avh.ckc.warmup

/** Observable transitions of the shared recipient attempt and individual participants. */
internal enum class TrafficWarmupLifecyclePhase {
    /** A participant requested start and can join the shared startup. */
    WAITING_FOR_PARTICIPANTS,
    /** The context opened discovery for a recipient session. */
    DISCOVERING,
    /** Warm-up consumers are ready and the recipient accepted the readiness publication. */
    READY,
    /** The warm-up period has started. */
    WARMING,
    /** The recipient detected an interruption and recorded its first reason. */
    WARMUP_INTERRUPTED,
    /** The context is draining the recipient session and delivering results. */
    COMPLETING,
    /** An active overload signal caused the recipient to skip or finish warming. */
    OVERLOAD_DECISION,
    /** The participant received its first non-empty main assignment following an overload decision. */
    OVERLOAD_MAIN_ASSIGNED,
    /** The recipient selected cold startup after cleanup. */
    COLD_FALLBACK,
    /** A participant's main runtime completed Kafka readiness. */
    MAIN_READY,
    /** A participant completed its stop cleanup. */
    PARTICIPANT_STOPPED,
    /** The context could not establish initial control readiness. */
    CONTROL_UNAVAILABLE,
    /** The recipient attempt recorded its outcome, including any incomplete cleanup. */
    RECIPIENT_FINISHED
}

/**
 * Event emitted by [TrafficWarmupContextConfiguration.onLifecycleEvent].
 *
 * [participantId] is set for participant-scoped events. [sessionId] is set after discovery assigns
 * one, or on [TrafficWarmupLifecyclePhase.MAIN_READY] when reporting recovery. [reasonCode] records
 * an interruption or fallback when available. [durationMillis] measures from warming start to the
 * recipient summary and is absent if warming never started. [processedRecords] counts queued
 * terminal handler outcomes, including failures. It excludes policy discards and is absent on other
 * events. [recoveryDurationMillis] is set when main readiness follows a recorded interruption.
 */
internal data class TrafficWarmupLifecycleEvent(
    val phase: TrafficWarmupLifecyclePhase,
    val participantId: String? = null,
    val sessionId: String? = null,
    val reasonCode: String? = null,
    val durationMillis: Long? = null,
    val processedRecords: Long? = null,
    /** Elapsed time between observing a warm-up interruption and this participant becoming MAIN_READY. */
    val recoveryDurationMillis: Long? = null,
    val overload: TrafficWarmupOverloadEvent? = null,
    /** Participants sharing the recipient attempt for a group-scoped event. */
    val participantIds: Set<String> = emptySet()
)

/** Details of an overload transition. Assignment latency is measured from detection at the source. */
internal data class TrafficWarmupOverloadEvent(
    val sourceInstanceId: String,
    val sourceParticipantId: String,
    val groupId: String,
    val queueFillFraction: Double,
    val decision: WarmupOverloadDecision,
    val assignmentDelayMillis: Long? = null
)

/**
 * Kafka coordinates of a confirmed forwarding append. [sessionId] correlates within one
 * logical recipient session. Source and destination offsets refer to their respective partitions.
 */
internal data class TrafficWarmupForwardedEvent(
    val sessionId: String,
    val sourceTopic: String,
    val sourcePartition: Int,
    val sourceOffset: Long,
    val destinationTopic: String,
    val destinationPartition: Int,
    val destinationOffset: Long
)
