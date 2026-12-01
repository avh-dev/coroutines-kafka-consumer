package avh.ckc.core.polling.partition.offset

import java.lang.System.arraycopy
import kotlin.math.max

/**
 * Tracks processed offsets and determines the highest offset that can be safely committed.
 *
 * An offset is eligible for commit only if all preceding offsets have been marked as processed.
 * Offsets are stored in a ring buffer of 64-bit words.
 */
internal class OffsetTracker(
    initialProcessedOffset: Long,
    initialCapacity: Int = 128,
    private val maxCapacityBits: Int = 1_048_576
) {

    /** Smallest capacity compaction may retain, independent from a restored snapshot's current size. */
    private val minimumCapacityBits = ceilPow2(max(128, initialCapacity))

    init {
        require(maxCapacityBits >= minimumCapacityBits && maxCapacityBits.isPowerOfTwo()) {
            "Offset tracker maximum capacity must be a power of two and >= $minimumCapacityBits"
        }
    }

    /** Highest contiguous offset known to be fully processed. */
    var lastProcessedOffset: Long = max(-1, initialProcessedOffset)
        private set

    private var completedAheadCount = 0
    // Restored bits and gaps in Kafka's offset sequence do not count as record completions.
    private var completedRecordsCount = 0L
    // This high-water mark is only used for the window size while it is ahead of the frontier.
    private var highestMarkedOffset = lastProcessedOffset

    /**
     * Ring bitset capacity in bits.
     * A minimum of two 64-bit words is required to handle out-of-order offsets.
     */
    private var capacityBits = minimumCapacityBits

    /** Bitset buffer (each Long = 64 bits). */
    private var words: LongArray = LongArray(capacityBits ushr 6)

    /** Mask to find an index in a ring buffer */
    private var wordMask = words.size - 1

    /** Offset corresponding to bitIndex 0. */
    private var headWordOffset: Long = lastProcessedOffset + 1

    /** Initial word in a ring buffer */
    private var headWordIndex = 0

    /**
     * Restores a tracker from a previously serialized snapshot.
     *
     * [initialProcessedOffset] is intentionally supplied by the caller because Kafka stores the committed offset
     * separately from commit metadata. A snapshot is created for the same processed frontier that is committed to
     * Kafka, so the committed offset restores that frontier while the snapshot carries the remaining ring internals.
     * The restored tracker initially keeps the snapshot capacity, but [compact] may later shrink it back toward
     * [initialCapacity] when the restored live range no longer requires the larger ring.
     */
    constructor(
        initialProcessedOffset: Long,
        snapshot: OffsetTrackerSnapshot,
        initialCapacity: Int = 128,
        maxCapacityBits: Int = 1_048_576
    ) : this(initialProcessedOffset, initialCapacity, maxCapacityBits) {
        val snapshotWords = snapshot.words
        require(snapshotWords.size >= 2) { "Offset tracker snapshot must contain at least two words" }
        require(snapshotWords.size.isPowerOfTwo()) { "Offset tracker snapshot word count must be a power of two" }
        require(snapshot.headWordIndex in snapshotWords.indices) { "Offset tracker snapshot head index is out of bounds" }
        require(snapshot.headWordOffset <= this.lastProcessedOffset + 1) {
            "Offset tracker snapshot head is ahead of the first uncommitted offset"
        }
        require(snapshotWords.size.toLong() * 64L <= maxCapacityBits) {
            "Offset tracker snapshot exceeds configured maximum capacity"
        }
        words = snapshotWords
        capacityBits = words.size shl 6
        wordMask = words.size - 1
        headWordIndex = snapshot.headWordIndex
        headWordOffset = snapshot.headWordOffset

        // The head word can still contain bits covered by the committed offset.
        val firstLiveBit = (lastProcessedOffset - headWordOffset + 1).coerceAtMost(capacityBits.toLong()).toInt()
        val firstLiveWord = firstLiveBit ushr 6
        for (logicalWordIndex in firstLiveWord until words.size) {
            val wordIndex = (headWordIndex + logicalWordIndex) and wordMask
            var marked = words[wordIndex]
            if (logicalWordIndex == firstLiveWord) {
                marked = marked and (-1L shl (firstLiveBit and 63))
            }
            if (marked == 0L) continue
            completedAheadCount += marked.countOneBits()
            highestMarkedOffset = headWordOffset + logicalWordIndex * 64L + (63 - marked.countLeadingZeroBits())
        }
    }

    /**
     * Marks an offset as processed.
     * Commit advancement is handled separately.
     * Thread-safe and designed for a hot path with minimal overhead.
     */
    fun markProcessed(offset: Long) {
        synchronized(this) {
            if (offset <= lastProcessedOffset) return

            val bitIndex = bitIndex(offset)
            require(bitIndex < maxCapacityBits) {
                "Offset $offset exceeds the configured tracking window starting at $headWordOffset"
            }
            if (bitIndex >= capacityBits) {
                extendCapacity(bitIndex)
            }

            val wordIndex = ((bitIndex ushr 6) + headWordIndex) and wordMask

            /*
             * Note: bitIndex may exceed 63, but this is safe.
             * On the JVM, shift operations on Long use only the lower 6 bits of the shift distance,
             * so (1L shl bitIndex) is equivalent to (1L shl (bitIndex and 63)).
             * Adding an explicit mask would be redundant here.
             */
            val bit = 1L shl bitIndex
            val previous = words[wordIndex]
            if ((previous and bit) != 0L) return
            words[wordIndex] = previous or bit
            completedAheadCount++
            completedRecordsCount++
            highestMarkedOffset = max(highestMarkedOffset, offset)
        }
    }

    /** Marks every offset in `[fromInclusive, toExclusive)` as processed. */
    fun markProcessedRange(fromInclusive: Long, toExclusive: Long) {
        synchronized(this) {
            val firstOffset = max(fromInclusive, lastProcessedOffset + 1)
            if (firstOffset >= toExclusive) return
            val lastOffset = toExclusive - 1
            val lastBitIndex = bitIndex(lastOffset)
            if (lastBitIndex >= capacityBits) {
                extendCapacity(lastBitIndex)
            }

            var currentBitIndex = firstOffset - headWordOffset
            val endBitIndex = toExclusive - headWordOffset
            while (currentBitIndex < endBitIndex) {
                val bitInWord = (currentBitIndex and 63L).toInt()
                val bitCount = minOf((64 - bitInWord).toLong(), endBitIndex - currentBitIndex).toInt()
                val logicalWordIndex = (currentBitIndex ushr 6).toInt()
                val wordIndex = (logicalWordIndex + headWordIndex) and wordMask
                val lowBits = if (bitCount == 64) -1L else (1L shl bitCount) - 1L
                val bits = lowBits shl bitInWord
                val previous = words[wordIndex]
                completedAheadCount += (bits and previous.inv()).countOneBits()
                words[wordIndex] = previous or bits
                currentBitIndex += bitCount
            }
            highestMarkedOffset = max(highestMarkedOffset, lastOffset)
        }
    }

    /** Whether [offset] fits in the current bounded tracking window without exceeding its maximum ring size. */
    fun canTrack(offset: Long): Boolean =
        synchronized(this) {
            if (offset <= lastProcessedOffset) return true
            val index = offset - headWordOffset
            index in 0 until maxCapacityBits.toLong()
        }

    /**
     * Skips an observed Kafka offset gap without materializing it when it starts at the processed frontier.
     * Existing processed bits beyond the new head are rebased and preserved.
     */
    fun skipContiguousProcessedRange(fromInclusive: Long, toExclusive: Long): Boolean =
        synchronized(this) {
            if (fromInclusive >= toExclusive) return true
            if (fromInclusive > lastProcessedOffset + 1) return false
            if (toExclusive <= lastProcessedOffset + 1) return true

            val rebasedWords = LongArray(words.size)
            var removedCount = 0
            for (logicalWordIndex in words.indices) {
                val physicalWordIndex = (headWordIndex + logicalWordIndex) and wordMask
                var marked = words[physicalWordIndex]
                while (marked != 0L) {
                    val bitInWord = marked.countTrailingZeroBits()
                    val oldBitIndex = logicalWordIndex.toLong() * 64L + bitInWord
                    val offset = headWordOffset + oldBitIndex
                    val newBitIndex = offset - toExclusive
                    if (newBitIndex in 0 until capacityBits.toLong()) {
                        val newWordIndex = (newBitIndex ushr 6).toInt()
                        rebasedWords[newWordIndex] = rebasedWords[newWordIndex] or (1L shl newBitIndex.toInt())
                    } else if (offset > lastProcessedOffset) {
                        removedCount++
                    }
                    marked = marked and (marked - 1)
                }
            }

            lastProcessedOffset = toExclusive - 1
            completedAheadCount -= removedCount
            words = rebasedWords
            headWordOffset = toExclusive
            headWordIndex = 0
            true
        }

    /**
     * Returns whether [offset] is already known as processed.
     *
     * Offsets at or below [lastProcessedOffset] are considered processed by definition. Offsets beyond the
     * current ring capacity are not tracked yet and therefore are not considered processed.
     */
    fun isProcessed(offset: Long): Boolean =
        synchronized(this) {
            if (offset <= lastProcessedOffset) return true

            val bitIndex = (offset - headWordOffset).toInt()
            if (bitIndex < 0 || bitIndex >= capacityBits) return false

            val wordIndex = ((bitIndex ushr 6) + headWordIndex) and wordMask
            (words[wordIndex] and (1L shl bitIndex)) != 0L
        }

    /** Advances the processed frontier to the first gap. */
    fun advanceProcessedFrontier() {
        synchronized(this) {
            val mask = wordMask
            var head = headWordIndex
            var offset = headWordOffset

            /*
             * Fast-forward through fully completed words.
             *
             * A word with value -1L means all 64 bits are set (i.e. all offsets in this block are processed).
             * Such words can be safely skipped and reset so that they can be reused when the ring wraps around.
             */
            while (words[head] == -1L) {
                words[head] = 0L
                head = (head + 1) and mask
                offset += 64
            }
            // Persist updated head position
            headWordIndex = head
            headWordOffset = offset

            /*
             * Determine the highest contiguous offset that can be committed.
             *
             * We invert the current word and count trailing zero bits:
             *  - inversion turns the first 0-bit (gap) into the first 1-bit
             *  - countTrailingZeroBits() gives the index of that gap
             *
             * The resulting offset is:
             *   (base offset of this word) + (index of first gap) - 1
             */
            val offsetToCommit = offset - 1L + words[head].inv().countTrailingZeroBits()

            // Commit only if progress has been made.
            if (offsetToCommit > lastProcessedOffset) {
                completedAheadCount -= (offsetToCommit - lastProcessedOffset).toInt()
                lastProcessedOffset = offsetToCommit
            }
        }
    }

    val bitCapacity: Int
        get() = synchronized(this) { capacityBits }

    val completedAhead: Int
        get() = synchronized(this) { completedAheadCount }

    val completedRecords: Long
        get() = synchronized(this) { completedRecordsCount }

    // Advancing the frontier moves offsets out of completedAheadCount without changing this total.
    val snapshotProgress: Long
        get() = synchronized(this) { lastProcessedOffset + completedAheadCount }

    val holeOffsets: Int
        get() = synchronized(this) {
            val windowSize = (highestMarkedOffset - lastProcessedOffset).coerceAtLeast(0).toInt()
            windowSize - completedAheadCount
        }

    /**
     * Shrinks an oversized ring when its live words fit into at most one quarter of the current storage.
     *
     * Compaction requires at least a fourfold reduction to avoid frequent reallocations.
     * It preserves ring order and never shrinks below the configured initial capacity.
     */
    fun compact() {
        synchronized(this) {
            val targetWordCount = compactedWordCount() ?: return
            words = copyLogicalWords(targetWordCount)
            capacityBits = targetWordCount shl 6
            wordMask = targetWordCount - 1
            headWordIndex = 0
        }
    }

    private fun compactedWordCount(): Int? {
        val minimumWordCount = minimumCapacityBits ushr 6
        if (minimumWordCount > words.size / COMPACTION_RATIO) return null

        var requiredWordCount = minimumWordCount
        for (logicalWordIndex in words.lastIndex downTo 0) {
            val physicalWordIndex = (headWordIndex + logicalWordIndex) and wordMask
            if (words[physicalWordIndex] != 0L) {
                requiredWordCount = max(minimumWordCount, logicalWordIndex + 1)
                break
            }
        }

        val targetWordCount = ceilPow2(requiredWordCount)
        return targetWordCount.takeIf { it <= words.size / COMPACTION_RATIO }
    }

    private fun copyLogicalWords(wordCount: Int): LongArray {
        val copiedWords = LongArray(wordCount)
        val tailWordCount = minOf(wordCount, words.size - headWordIndex)
        arraycopy(words, headWordIndex, copiedWords, 0, tailWordCount)
        val wrappedWordCount = wordCount - tailWordCount
        if (wrappedWordCount > 0) {
            arraycopy(words, 0, copiedWords, tailWordCount, wrappedWordCount)
        }
        return copiedWords
    }

    /**
     * Captures current ring state.
     *
     * The words array is copied while holding the tracker lock; [OffsetTrackerSnapshot] itself does not add
     * defensive copies and is treated as immutable by convention inside the offset package.
     */
    fun snapshot(): OffsetTrackerSnapshot =
        synchronized(this) {
            OffsetTrackerSnapshot(
                headWordOffset = headWordOffset,
                headWordIndex = headWordIndex,
                words = words.copyOf()
            )
        }

    /**
     * Returns the smallest power of two greater than or equal to [v].
     *
     *  Assumes v > 1 (initial words size >= 2 and monotonically increasing),
     *  therefore no validation of (v - 1) is required.
     */
    private fun ceilPow2(v: Int) = 1 shl (32 - (v - 1).countLeadingZeroBits())

    private fun Int.isPowerOfTwo() = this > 0 && (this and (this - 1)) == 0

    private fun bitIndex(offset: Long): Int {
        val index = offset - headWordOffset
        require(index in 0..Int.MAX_VALUE.toLong()) {
            "Offset $offset is outside the trackable range starting at $headWordOffset"
        }
        return index.toInt()
    }

    /**
     * Extends ring buffer capacity to be able to store bitIndex
     */
    private fun extendCapacity(bitIndex: Int) {
        val newSize = ceilPow2((bitIndex ushr 6) + 1)
        require(newSize.toLong() * 64L <= maxCapacityBits) {
            "Offset tracker capacity would exceed configured maximum of $maxCapacityBits bits"
        }
        val newWords = LongArray(newSize)

        // The current storage is a ring. To grow it, we "unwrap" the ring into a linear layout
        // so that the logical head word becomes index 0 in the new array.
        arraycopy(words, headWordIndex, newWords, 0, words.size - headWordIndex)
        arraycopy(words, 0, newWords, words.size - headWordIndex, headWordIndex)

        words = newWords
        capacityBits = newSize shl 6
        wordMask = newSize - 1
        headWordIndex = 0
    }

    private companion object {
        const val COMPACTION_RATIO = 4
    }

}
