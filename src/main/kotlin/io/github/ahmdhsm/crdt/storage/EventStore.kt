package io.github.ahmdhsm.crdt.storage

import io.github.ahmdhsm.crdt.model.LedgerEvent
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * Durable-by-contract log of CRDT operations.
 *
 * The store is an append-only set keyed by immutable [LedgerEvent.eventId].
 * Re-appending an existing id is a no-op, which makes retries idempotent. Reads
 * always return events in HLC/event-id order so every projection sees the same
 * sequence regardless of insertion order.
 */
interface EventStore {
    /** Returns `true` only when [event] was newly inserted. */
    suspend fun appendIfAbsent(event: LedgerEvent): Boolean

    /** Returns every stored event in deterministic causal order. */
    suspend fun getAllOrdered(): List<LedgerEvent>

    /** Returns events for [entryId] in deterministic causal order. */
    suspend fun getByEntryIdOrdered(entryId: String): List<LedgerEvent>

    /** Returns whether an event with [eventId] has already been stored. */
    suspend fun contains(eventId: String): Boolean

    /** Returns the stored event with [eventId], or `null` when it is new. */
    suspend fun getById(eventId: String): LedgerEvent?
}

/**
 * In-memory [EventStore] guarded by a coroutine [Mutex].
 *
 * Suitable for JVM reference use and tests; a production store can implement
 * the same interface with database uniqueness on `eventId`.
 */
class InMemoryEventStore : EventStore {
    private val mutex = Mutex()
    private val eventsById: MutableMap<String, LedgerEvent> = LinkedHashMap()

    override suspend fun appendIfAbsent(event: LedgerEvent): Boolean = mutex.withLock {
        if (eventsById.containsKey(event.eventId)) {
            false
        } else {
            eventsById[event.eventId] = event
            true
        }
    }

    override suspend fun getAllOrdered(): List<LedgerEvent> = mutex.withLock {
        eventsById.values.sorted()
    }

    override suspend fun getByEntryIdOrdered(entryId: String): List<LedgerEvent> = mutex.withLock {
        eventsById.values.filter { it.entryId == entryId }.sorted()
    }

    override suspend fun contains(eventId: String): Boolean = mutex.withLock {
        eventsById.containsKey(eventId)
    }

    override suspend fun getById(eventId: String): LedgerEvent? = mutex.withLock {
        eventsById[eventId]
    }
}
