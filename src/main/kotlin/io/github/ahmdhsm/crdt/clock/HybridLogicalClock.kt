package io.github.ahmdhsm.crdt.clock

import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Raised when a remote timestamp is too far in the future relative to the local
 * wall clock to be trusted as causal input.
 */
class ClockDriftExceededException(
    val remote: HlcTimestamp,
    val localPhysicalTimeMs: Long,
    val maxAllowedDriftMs: Long,
) : IllegalArgumentException(
    "Remote physical time ${remote.physicalTimeMs} ms exceeds local wall time " +
        "$localPhysicalTimeMs ms by more than $maxAllowedDriftMs ms",
)

/**
 * Thread-safe Hybrid Logical Clock implementation.
 *
 * Invariants maintained under the internal [Mutex]:
 *  - every value returned by [now] is strictly greater than every previously
 *    returned value on this node, even if the wall clock jumps backwards;
 *  - every value returned by [updateFromRemote] is strictly greater than both
 *    the previous local value and the observed remote value;
 *  - an implausibly future remote timestamp is rejected without mutating local
 *    clock state.
 *
 * @param nodeId unique, stable node identifier used as the total-order tie-breaker.
 * @param wallClockProvider injectable wall clock in milliseconds; injected so
 * clock skew and same-millisecond collisions can be tested deterministically.
 * @param maxAllowedDriftMs maximum tolerated remote-physical minus local-wall gap.
 */
class HybridLogicalClock(
    val nodeId: String,
    private val wallClockProvider: () -> Long,
    val maxAllowedDriftMs: Long = 60_000L,
) {
    private val mutex = Mutex()
    private var last: HlcTimestamp? = null

    /**
     * Advances the clock using only local wall time and returns a timestamp that
     * is strictly greater than any previously issued timestamp on this node.
     */
    suspend fun now(): HlcTimestamp = mutex.withLock {
        val physical = wallClockProvider()
        val previous = last

        val next = if (previous == null || physical > previous.physicalTimeMs) {
            HlcTimestamp(physicalTimeMs = physical, logicalCounter = 0, nodeId = nodeId)
        } else {
            previous.copy(logicalCounter = incremented(previous.logicalCounter))
        }

        last = next
        next
    }

    /**
     * Advances causal time after observing a remote timestamp.
     *
     * The returned timestamp is strictly greater than [remote] and the previous
     * local value. A [ClockDriftExceededException] is returned (never thrown) when
     * the remote physical time is implausibly far ahead; local state is unchanged
     * in that case.
     */
    suspend fun updateFromRemote(remote: HlcTimestamp): Result<HlcTimestamp> = mutex.withLock {
        val localPhysical = wallClockProvider()
        if (remote.physicalTimeMs > localPhysical &&
            remote.physicalTimeMs - localPhysical > maxAllowedDriftMs
        ) {
            return@withLock Result.failure(
                ClockDriftExceededException(remote, localPhysical, maxAllowedDriftMs),
            )
        }

        val previous = last ?: HlcTimestamp(localPhysical, 0, nodeId)
        val nextPhysical = maxOf(localPhysical, previous.physicalTimeMs, remote.physicalTimeMs)
        val nextLogical = when {
            nextPhysical > previous.physicalTimeMs && nextPhysical > remote.physicalTimeMs -> 0
            remote.physicalTimeMs > previous.physicalTimeMs -> incremented(remote.logicalCounter)
            previous.physicalTimeMs > remote.physicalTimeMs -> incremented(previous.logicalCounter)
            else -> incremented(maxOf(previous.logicalCounter, remote.logicalCounter))
        }

        val next = HlcTimestamp(nextPhysical, nextLogical, nodeId)
        last = next
        Result.success(next)
    }

    private fun incremented(value: Int): Int {
        check(value < Int.MAX_VALUE) { "HLC logical counter exhausted on node '$nodeId'" }
        return value + 1
    }
}
