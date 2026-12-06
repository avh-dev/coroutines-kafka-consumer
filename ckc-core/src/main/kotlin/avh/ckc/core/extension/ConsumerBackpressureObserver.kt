package avh.ckc.core.extension

import org.apache.kafka.common.TopicPartition

/**
 * Receives runtime transitions from Kafka poll threads. Calls can overlap across poll loops.
 * Callbacks must return promptly and must not throw or call back into the consumer.
 */
interface ConsumerBackpressureObserver {
    /** A single notification for the first non-empty partition assignment in the runtime. */
    fun onFirstAssignment()

    /** A successful Kafka pause due to queue or offset-tracker pressure. */
    fun onPaused(pollLoopId: Int, partitions: Set<TopicPartition>)

    /** A partition ceased to be paused, including when its assignment ended. */
    fun onResumed(pollLoopId: Int, partitions: Set<TopicPartition>)
}
