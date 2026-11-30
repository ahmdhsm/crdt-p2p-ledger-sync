package io.github.ahmdhsm.crdt.model

import io.github.ahmdhsm.crdt.clock.HlcTimestamp

/**
 * Immutable operation that can be replayed in any arrival order.
 *
 * Events are ordered by `(timestamp, eventId)`. The timestamp is already
 * node-unique, and [eventId] is a final deterministic tie-breaker for callers
 * that construct events from an external stream. All reducers must sort by this
 * comparison before projecting state; never by arrival order or by a local
 * sequence number.
 */
sealed interface LedgerEvent : Comparable<LedgerEvent> {
    val eventId: String
    val entryId: String
    val timestamp: HlcTimestamp

    override fun compareTo(other: LedgerEvent): Int {
        val timestampComparison = timestamp.compareTo(other.timestamp)
        return if (timestampComparison != 0) {
            timestampComparison
        } else {
            eventId.compareTo(other.eventId)
        }
    }
}

/**
 * Establishes the initial amount and description of an entry.
 *
 * The first `CreateEntry` in HLC order wins; later creates for the same entry
 * are ignored so that a duplicated or conflicting origin cannot be applied twice.
 */
data class CreateEntry(
    override val eventId: String,
    override val entryId: String,
    override val timestamp: HlcTimestamp,
    val initialAmountMinor: Long,
    val description: String,
) : LedgerEvent {
    init {
        require(eventId.isNotBlank()) { "eventId must not be blank" }
        require(entryId.isNotBlank()) { "entryId must not be blank" }
        require(description.isNotBlank()) { "description must not be blank" }
    }
}

/**
 * Commutes a signed adjustment into the current amount instead of overwriting it.
 *
 * Because addition is commutative and associative, two offline terminals may
 * adjust the same entry concurrently without either edit being lost. A delta
 * whose HLC sorts before its `CreateEntry` is accumulated onto a placeholder and
 * folded into the initial amount when the create is observed.
 */
data class AdjustDelta(
    override val eventId: String,
    override val entryId: String,
    override val timestamp: HlcTimestamp,
    val deltaMinor: Long,
    val updatedDescription: String? = null,
) : LedgerEvent {
    init {
        require(eventId.isNotBlank()) { "eventId must not be blank" }
        require(entryId.isNotBlank()) { "entryId must not be blank" }
    }
}

/**
 * Irreversible tombstone for an entry.
 *
 * Once applied in HLC order, all later creates and deltas for the entry are
 * ignored, so a delayed offline adjustment cannot resurrect voided money.
 */
data class VoidEntry(
    override val eventId: String,
    override val entryId: String,
    override val timestamp: HlcTimestamp,
    val reason: String,
) : LedgerEvent {
    init {
        require(eventId.isNotBlank()) { "eventId must not be blank" }
        require(entryId.isNotBlank()) { "entryId must not be blank" }
        require(reason.isNotBlank()) { "reason must not be blank" }
    }
}
