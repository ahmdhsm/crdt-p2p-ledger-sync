package io.github.ahmdhsm.crdt.sync

import io.github.ahmdhsm.crdt.clock.HlcTimestamp
import io.github.ahmdhsm.crdt.clock.HybridLogicalClock
import io.github.ahmdhsm.crdt.model.AdjustDelta
import io.github.ahmdhsm.crdt.model.CreateEntry
import io.github.ahmdhsm.crdt.model.LedgerEntryState
import io.github.ahmdhsm.crdt.model.LedgerEvent
import io.github.ahmdhsm.crdt.model.LedgerSnapshot
import io.github.ahmdhsm.crdt.model.VoidEntry
import io.github.ahmdhsm.crdt.storage.EventStore
import io.github.ahmdhsm.crdt.storage.InMemoryEventStore
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Operation-based CRDT merge engine for a single node.
 *
 * Local writes and remote batches are appended to an idempotent [EventStore].
 * The exposed [snapshot] is always derived from a fresh, pure
 * [projectEvents] call over the store's deterministic ordering. Because the
 * reducer never observes arrival order or local wall time, any set of nodes that
 * receives the same event set converges to the same [LedgerSnapshot].
 *
 * All mutable coordination is serialized by an internal [Mutex]; the store and
 * clock have their own locks, so concurrent local and remote operations remain
 * safe without blocking callers outside this engine. Local writes first check
 * `store.getById(eventId)` under that mutex, so a duplicate retry returns the
 * original event without advancing the HLC.
 */
class CausalMergeEngine(
    val nodeId: String,
    val clock: HybridLogicalClock,
    private val store: EventStore = InMemoryEventStore(),
) {
    private val mutex = Mutex()
    private val mutableSnapshot = MutableStateFlow(LedgerSnapshot.EMPTY)

    /** Latest projected ledger state; equal values are conflated by StateFlow. */
    val snapshot: StateFlow<LedgerSnapshot> = mutableSnapshot.asStateFlow()

    /** Records a create locally and returns the event to replicate. */
    suspend fun recordCreate(
        eventId: String,
        entryId: String,
        initialAmountMinor: Long,
        description: String,
    ): LedgerEvent = mutex.withLock {
        store.getById(eventId)?.let { return@withLock it }
        appendLocalLocked(
            CreateEntry(eventId, entryId, clock.now(), initialAmountMinor, description),
        )
    }

    /** Records a commutative signed adjustment locally. */
    suspend fun recordDelta(
        eventId: String,
        entryId: String,
        deltaMinor: Long,
        updatedDescription: String? = null,
    ): LedgerEvent = mutex.withLock {
        store.getById(eventId)?.let { return@withLock it }
        appendLocalLocked(
            AdjustDelta(eventId, entryId, clock.now(), deltaMinor, updatedDescription),
        )
    }

    /** Records an irreversible tombstone locally. */
    suspend fun recordVoid(
        eventId: String,
        entryId: String,
        reason: String,
    ): LedgerEvent = mutex.withLock {
        store.getById(eventId)?.let { return@withLock it }
        appendLocalLocked(
            VoidEntry(eventId, entryId, clock.now(), reason),
        )
    }

    /**
     * Merges a batch received from a peer.
     *
     * Each remote timestamp is offered to the HLC for causal advancement; drift
     * failures are counted but do not prevent the event from being stored.
     * Duplicates and reordered packets are naturally idempotent because the
     * store keys on `eventId` and the reducer sorts before projecting.
     */
    suspend fun mergeRemoteBatch(remoteEvents: List<LedgerEvent>): MergeReport = mutex.withLock {
        var accepted = 0
        var duplicates = 0
        var driftRejections = 0

        for (event in remoteEvents) {
            if (clock.updateFromRemote(event.timestamp).isFailure) {
                driftRejections++
            }
            if (store.appendIfAbsent(event)) {
                accepted++
            } else {
                duplicates++
            }
        }

        if (accepted > 0) {
            refreshSnapshotLocked()
        }

        MergeReport(
            received = remoteEvents.size,
            accepted = accepted,
            duplicates = duplicates,
            driftRejections = driftRejections,
            snapshot = mutableSnapshot.value,
        )
    }

    /** Exports the full ordered log for replication to a peer. */
    suspend fun exportAllEvents(): List<LedgerEvent> = store.getAllOrdered()

    /** Caller must already hold [mutex]; a concurrent duplicate is still handled safely. */
    private suspend fun appendLocalLocked(event: LedgerEvent): LedgerEvent {
        if (store.appendIfAbsent(event)) {
            refreshSnapshotLocked()
            return event
        }
        return requireNotNull(store.getById(event.eventId)) {
            "Event ${event.eventId} was lost from the store during a concurrent append"
        }
    }

    private suspend fun refreshSnapshotLocked() {
        mutableSnapshot.value = projectEvents(store.getAllOrdered())
    }

    companion object {
        /**
         * Pure reducer: folds an ordered event list into a snapshot.
         *
         * Enforcing the two architectural invariants here keeps them testable in
         * isolation:
         *  1. Out-of-order delta safety - deltas that sort before their create
         *     are accumulated and folded into the initial amount exactly once.
         *  2. Tombstone dominance - a void is permanent; later creates and
         *     deltas for the same entry are ignored.
         *
         * Duplicate event ids are ignored, so the function is safe to call with
         * a list that has not been pre-deduplicated.
         */
        fun projectEvents(orderedEvents: List<LedgerEvent>): LedgerSnapshot {
            val states = LinkedHashMap<String, LedgerEntryState>()
            val seenEventIds = HashSet<String>()
            var lastAppliedTimestamp: HlcTimestamp? = null

            for (event in orderedEvents) {
                if (!seenEventIds.add(event.eventId)) continue

                val current = states[event.entryId] ?: LedgerEntryState(entryId = event.entryId)
                val next = when (event) {
                    is CreateEntry -> if (current.isVoided || current.isCreated) {
                        markApplied(current, event)
                    } else {
                        markApplied(
                            current.copy(
                                isCreated = true,
                                createAmountMinor = event.initialAmountMinor,
                                amountMinor = event.initialAmountMinor + current.preCreateDeltaMinor,
                                preCreateDeltaMinor = 0L,
                                description = event.description,
                            ),
                            event,
                        )
                    }

                    is AdjustDelta -> if (current.isVoided) {
                        markApplied(current, event)
                    } else {
                        markApplied(
                            current.copy(
                                amountMinor = current.amountMinor + event.deltaMinor,
                                preCreateDeltaMinor = if (current.isCreated) {
                                    current.preCreateDeltaMinor
                                } else {
                                    current.preCreateDeltaMinor + event.deltaMinor
                                },
                                description = event.updatedDescription ?: current.description,
                            ),
                            event,
                        )
                    }

                    is VoidEntry -> if (current.isVoided) {
                        markApplied(current, event)
                    } else {
                        markApplied(
                            current.copy(isVoided = true, voidReason = event.reason),
                            event,
                        )
                    }
                }

                states[event.entryId] = next
                val previousTimestamp = lastAppliedTimestamp
                if (previousTimestamp == null || event.timestamp > previousTimestamp) {
                    lastAppliedTimestamp = event.timestamp
                }
            }

            return LedgerSnapshot(
                entries = states.toSortedMap(),
                totalBalanceMinor = states.values.sumOf { it.effectiveAmountMinor },
                eventCount = seenEventIds.size,
                lastAppliedTimestamp = lastAppliedTimestamp,
            )
        }

        private fun markApplied(
            state: LedgerEntryState,
            event: LedgerEvent,
        ): LedgerEntryState {
            val previous = state.lastEventTimestamp
            val latest = if (previous == null || event.timestamp > previous) {
                event.timestamp
            } else {
                previous
            }

            return state.copy(
                appliedEventIds = state.appliedEventIds + event.eventId,
                lastEventTimestamp = latest,
            )
        }
    }
}
