package io.github.ahmdhsm.crdt.sync

import io.github.ahmdhsm.crdt.clock.HybridLogicalClock
import io.github.ahmdhsm.crdt.model.LedgerEvent
import kotlinx.coroutines.test.runTest
import kotlin.random.Random
import java.util.concurrent.atomic.AtomicLong
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class ConvergenceFuzzTest {

    @Test
    fun `one thousand offline operations converge across three nodes`() = runTest {
        val random = Random(SEED)
        val nodes = listOf("node-A", "node-B", "node-C").map { nodeId ->
            val wallClock = AtomicLong(1_700_000_000_000L)
            CausalMergeEngine(
                nodeId = nodeId,
                clock = HybridLogicalClock(
                    nodeId = nodeId,
                    wallClockProvider = { wallClock.getAndIncrement() },
                ),
            )
        }

        repeat(OPERATION_COUNT) { index ->
            val node = nodes[random.nextInt(nodes.size)]
            val entryId = ENTRY_IDS[random.nextInt(ENTRY_IDS.size)]
            val eventId = "op-$index"

            when (random.nextInt(100)) {
                in 0..19 -> node.recordCreate(
                    eventId = eventId,
                    entryId = entryId,
                    initialAmountMinor = random.nextLong(100L, 5_000L),
                    description = "create-$index",
                )

                in 20..74 -> node.recordDelta(
                    eventId = eventId,
                    entryId = entryId,
                    deltaMinor = random.nextLong(-500L, 1_000L),
                    updatedDescription = if (random.nextBoolean()) "delta-$index" else null,
                )

                else -> node.recordVoid(
                    eventId = eventId,
                    entryId = entryId,
                    reason = "void-$index",
                )
            }
        }

        val allEvents = buildList {
            nodes.forEach { addAll(it.exportAllEvents()) }
        }
        assertEquals(OPERATION_COUNT, allEvents.size)

        // Reconnect through different partitions: every node sees every event,
        // but in a different order, with different duplicate retries and batches.
        val batchSizes = listOf(17, 53, 31)
        nodes.forEachIndexed { index, node ->
            val packets = deliveryPlan(allEvents, Random(SEED + index))
            packets.chunked(batchSizes[index]).forEach { batch -> node.mergeRemoteBatch(batch) }
        }

        val expected = nodes.first().snapshot.value
        nodes.drop(1).forEachIndexed { offset, node ->
            assertEquals(expected, node.snapshot.value, "node-${offset + 2} diverged")
        }
        assertEquals(OPERATION_COUNT, expected.eventCount)
        assertTrue(expected.entries.isNotEmpty())
        assertEquals(
            expected.entries.values.sumOf { it.effectiveAmountMinor },
            expected.totalBalanceMinor,
        )
    }

    private fun deliveryPlan(events: List<LedgerEvent>, random: Random): List<LedgerEvent> = buildList {
        addAll(events.shuffled(random))
        repeat(events.size / 5) { add(events.random(random)) }
        shuffle(random)
    }

    private companion object {
        const val OPERATION_COUNT = 1_000
        const val SEED = 20_261_126L
        val ENTRY_IDS = listOf(
            "entry-1", "entry-2", "entry-3", "entry-4",
            "entry-5", "entry-6", "entry-7", "entry-8",
        )
    }
}
