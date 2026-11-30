package io.github.ahmdhsm.crdt.clock

/**
 * Immutable, totally ordered Hybrid Logical Clock (HLC) timestamp.
 *
 * The ordering is `(physicalTimeMs, logicalCounter, nodeId)`; the node id is a
 * deterministic lexicographical tie-breaker so that two nodes can never emit
 * the same timestamp for different events. This total order is the only
 * ordering used by the CRDT reducer, which is what makes convergence independent
 * of packet arrival order.
 *
 * The wire representation is fixed-width hex (`<16-hex-physical>-<8-hex-logical>-<nodeId>`),
 * so a lexicographical comparison of wire strings preserves the same order as
 * [compareTo] for equal-length node ids.
 */
data class HlcTimestamp(
    val physicalTimeMs: Long,
    val logicalCounter: Int,
    val nodeId: String,
) : Comparable<HlcTimestamp> {

    init {
        require(physicalTimeMs >= 0L) { "physicalTimeMs must be >= 0, was $physicalTimeMs" }
        require(logicalCounter >= 0) { "logicalCounter must be >= 0, was $logicalCounter" }
        require(nodeId.isNotBlank()) { "nodeId must not be blank" }
    }

    override fun compareTo(other: HlcTimestamp): Int {
        val physicalComparison = physicalTimeMs.compareTo(other.physicalTimeMs)
        if (physicalComparison != 0) return physicalComparison

        val logicalComparison = logicalCounter.compareTo(other.logicalCounter)
        if (logicalComparison != 0) return logicalComparison

        return nodeId.compareTo(other.nodeId)
    }

    /** Returns the canonical, fixed-width wire representation of this timestamp. */
    fun toWireString(): String = buildString {
        append(java.lang.Long.toHexString(physicalTimeMs).padStart(PHYSICAL_HEX_LENGTH, '0'))
        append(WIRE_SEPARATOR)
        append(java.lang.Integer.toHexString(logicalCounter).padStart(LOGICAL_HEX_LENGTH, '0'))
        append(WIRE_SEPARATOR)
        append(nodeId)
    }

    companion object {
        private const val PHYSICAL_HEX_LENGTH = 16
        private const val LOGICAL_HEX_LENGTH = 8
        private const val WIRE_SEPARATOR = '-'
        private const val EXPECTED_FORMAT = "<16-hex-physical>-<8-hex-logical>-<nodeId>"

        private val WIRE_PATTERN = Regex("^([0-9a-fA-F]{16})-([0-9a-fA-F]{8})-(.+)$")

        /**
         * Parses a canonical wire string.
         *
         * @throws IllegalArgumentException when [wire] does not match [EXPECTED_FORMAT].
         */
        @JvmStatic
        fun fromWireString(wire: String): HlcTimestamp {
            val match = WIRE_PATTERN.matchEntire(wire)
                ?: throw IllegalArgumentException(
                    "Invalid HLC wire string '$wire'; expected $EXPECTED_FORMAT",
                )

            return HlcTimestamp(
                physicalTimeMs = match.groupValues[1].toULong(radix = 16).toLong(),
                logicalCounter = match.groupValues[2].toUInt(radix = 16).toInt(),
                nodeId = match.groupValues[3],
            )
        }
    }
}
