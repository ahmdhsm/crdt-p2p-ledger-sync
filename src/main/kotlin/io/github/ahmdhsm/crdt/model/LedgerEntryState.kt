package io.github.ahmdhsm.crdt.model

import io.github.ahmdhsm.crdt.clock.HlcTimestamp

/**
 * Projected state of a single ledger entry.
 *
 * [amountMinor] is the raw accumulated amount. [preCreateDeltaMinor] exists so
 * that deltas observed before their create can be folded into the initial amount
 * exactly once. [isVoided] is monotonic: no event can set it back to `false`.
 */
data class LedgerEntryState(
    val entryId: String,
    val isCreated: Boolean = false,
    val amountMinor: Long = 0L,
    val description: String? = null,
    val isVoided: Boolean = false,
    val voidReason: String? = null,
    val createAmountMinor: Long = 0L,
    val preCreateDeltaMinor: Long = 0L,
    val lastEventTimestamp: HlcTimestamp? = null,
    val appliedEventIds: Set<String> = emptySet(),
) {
    /** The balance exposed to callers: voided entries always contribute zero. */
    val effectiveAmountMinor: Long
        get() = if (isVoided) 0L else amountMinor
}
