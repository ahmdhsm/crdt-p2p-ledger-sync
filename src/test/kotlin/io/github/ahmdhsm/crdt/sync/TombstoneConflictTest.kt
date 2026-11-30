package io.github.ahmdhsm.crdt.sync

import io.github.ahmdhsm.crdt.clock.HlcTimestamp
import io.github.ahmdhsm.crdt.clock.HybridLogicalClock
import io.github.ahmdhsm.crdt.model.AdjustDelta
import io.github.ahmdhsm.crdt.model.CreateEntry
import io.github.ahmdhsm.crdt.model.VoidEntry
import kotlinx.coroutines.test.runTest
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class TombstoneConflictTest {

    @Test
    fun `tombstone dominates concurrent delta regardless of arrival order`() = runTest {
        val create = CreateEntry("e-create", "entry-1", timestamp(1_000L), 500L, "Opening sale")
        val delta = AdjustDelta("e-delta", "entry-1", timestamp(2_000L), 250L, "Late top-up")
        val void = VoidEntry("e-void", "entry-1", timestamp(3_000L), "Fraud detected")
        val events = listOf(create, delta, void)

        val nodeA = newEngine("node-A")
        val nodeB = newEngine("node-B")
        val reportA = nodeA.mergeRemoteBatch(events.shuffled(Random(7)) + events.first())
        val reportB = nodeB.mergeRemoteBatch(events.shuffled(Random(11)))

        assertEquals(3, reportA.accepted)
        assertEquals(1, reportA.duplicates)
        assertEquals(nodeA.snapshot.value, nodeB.snapshot.value)
        val state = nodeA.snapshot.value.entries.getValue("entry-1")
        assertTrue(state.isVoided)
        assertEquals("Fraud detected", state.voidReason)
        assertEquals(0L, state.effectiveAmountMinor)
    }

    @Test
    fun `delta projected before create still contributes to final balance`() = runTest {
        val delta = AdjustDelta("e-delta", "entry-1", timestamp(1_000L), 125L, "Early adjustment")
        val create = CreateEntry("e-create", "entry-1", timestamp(2_000L), 1_000L, "Base amount")

        val engine = newEngine("node-C")
        engine.mergeRemoteBatch(listOf(create, delta).shuffled(Random(3)))

        val state = engine.snapshot.value.entries.getValue("entry-1")
        assertTrue(state.isCreated)
        assertEquals(1_125L, state.effectiveAmountMinor)
        assertEquals(1_000L, state.createAmountMinor)
        assertEquals(0L, state.preCreateDeltaMinor)
    }

    @Test
    fun `delta arriving after void cannot resurrect the entry`() = runTest {
        val create = CreateEntry("e-create", "entry-1", timestamp(1_000L), 500L, "Opening sale")
        val void = VoidEntry("e-void", "entry-1", timestamp(2_000L), "Customer reversal")
        val lateDelta = AdjustDelta("e-late", "entry-1", timestamp(4_000L), 999L, "Retry after reversal")

        val snapshot = CausalMergeEngine.projectEvents(listOf(lateDelta, void, create).sorted())

        val state = snapshot.entries.getValue("entry-1")
        assertTrue(state.isVoided)
        assertEquals(0L, state.effectiveAmountMinor)
        assertEquals("Customer reversal", state.voidReason)
        assertEquals(3, snapshot.eventCount)
    }

    private fun timestamp(physicalMs: Long): HlcTimestamp = HlcTimestamp(physicalMs, 0, "source-node")

    private fun newEngine(nodeId: String): CausalMergeEngine = CausalMergeEngine(
        nodeId = nodeId,
        clock = HybridLogicalClock(nodeId = nodeId, wallClockProvider = { 2_000L }),
    )
}
