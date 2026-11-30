package io.github.ahmdhsm.crdt.sync

import io.github.ahmdhsm.crdt.clock.HlcTimestamp
import io.github.ahmdhsm.crdt.clock.HybridLogicalClock
import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals

class CausalMergeEngineTest {

    @Test
    fun `duplicate local event id does not advance the HLC`() = runTest {
        val wallTimes = mutableListOf(1_000L, 1_001L)
        val clock = HybridLogicalClock("node-A", { wallTimes.removeAt(0) })
        val engine = CausalMergeEngine("node-A", clock)

        val first = engine.recordDelta("evt-1", "entry-1", 10L)
        val retry = engine.recordDelta("evt-1", "entry-1", 999L)

        assertEquals(first, retry)
        assertEquals(1, engine.exportAllEvents().size)
        assertEquals(HlcTimestamp(1_000L, 0, "node-A"), first.timestamp)
        assertEquals(1, wallTimes.size)
        assertEquals(HlcTimestamp(1_001L, 0, "node-A"), clock.now())
    }
}
