package io.github.ahmdhsm.crdt.model

import io.github.ahmdhsm.crdt.clock.HlcTimestamp

/**
 * Immutable result of projecting a totally ordered event log.
 *
 * Two nodes that have seen the same events must produce structurally equal
 * snapshots, including [eventCount] and [lastAppliedTimestamp]. Entries are
 * keyed by `entryId` and exposed in sorted key order for stable rendering.
 */
data class LedgerSnapshot(
    val entries: Map<String, LedgerEntryState>,
    val totalBalanceMinor: Long,
    val eventCount: Int,
    val lastAppliedTimestamp: HlcTimestamp? = null,
) {
    companion object {
        val EMPTY: LedgerSnapshot = LedgerSnapshot(
            entries = emptyMap(),
            totalBalanceMinor = 0L,
            eventCount = 0,
            lastAppliedTimestamp = null,
        )
    }
}
