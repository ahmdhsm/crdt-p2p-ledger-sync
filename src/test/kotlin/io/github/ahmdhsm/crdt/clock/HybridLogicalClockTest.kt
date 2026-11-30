package io.github.ahmdhsm.crdt.clock

import kotlinx.coroutines.test.runTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertTrue

class HybridLogicalClockTest {

    @Test
    fun `backward wall clock jumps still produce strictly increasing timestamps`() = runTest {
        val wallTimes = mutableListOf(1_000L, 900L, 899L, 950L)
        val clock = HybridLogicalClock(nodeId = "node-A", wallClockProvider = { wallTimes.removeAt(0) })

        val first = clock.now()
        val second = clock.now()
        val third = clock.now()
        val fourth = clock.now()

        assertEquals(HlcTimestamp(1_000L, 0, "node-A"), first)
        assertEquals(HlcTimestamp(1_000L, 1, "node-A"), second)
        assertEquals(HlcTimestamp(1_000L, 2, "node-A"), third)
        assertEquals(HlcTimestamp(1_000L, 3, "node-A"), fourth)
        assertTrue(first < second && second < third && third < fourth)
        assertTrue(wallTimes.isEmpty())
    }

    @Test
    fun `same millisecond calls increment the logical counter`() = runTest {
        val clock = HybridLogicalClock(nodeId = "pos-terminal-a", wallClockProvider = { 42L })

        val first = clock.now()
        val second = clock.now()
        val third = clock.now()

        assertEquals(42L, first.physicalTimeMs)
        assertEquals(0, first.logicalCounter)
        assertEquals(1, second.logicalCounter)
        assertEquals(2, third.logicalCounter)
        assertEquals(listOf(first, second, third), listOf(first, second, third).sorted())
    }

    @Test
    fun `remote observation advances causal time beyond remote and local`() = runTest {
        val clock = HybridLogicalClock(nodeId = "node-A", wallClockProvider = { 100L })
        val local = clock.now()
        val remote = HlcTimestamp(200L, 7, "node-B")

        val result = clock.updateFromRemote(remote)

        assertTrue(result.isSuccess)
        val advanced = result.getOrThrow()
        assertEquals(HlcTimestamp(200L, 8, "node-A"), advanced)
        assertTrue(advanced > remote)
        assertTrue(advanced > local)

        val afterRemote = clock.now()
        assertEquals(HlcTimestamp(200L, 9, "node-A"), afterRemote)
        assertTrue(afterRemote > advanced)
    }

    @Test
    fun `excessive future drift is rejected without mutating local state`() = runTest {
        val clock = HybridLogicalClock(
            nodeId = "node-A",
            wallClockProvider = { 1_000L },
            maxAllowedDriftMs = 60_000L,
        )
        val remote = HlcTimestamp(1_000L + 60_001L, 0, "node-B")

        val result = clock.updateFromRemote(remote)

        assertTrue(result.isFailure)
        assertIs<ClockDriftExceededException>(result.exceptionOrNull())
        assertEquals(HlcTimestamp(1_000L, 0, "node-A"), clock.now())
    }

    @Test
    fun `invalid timestamp components are rejected`() {
        assertFailsWith<IllegalArgumentException> { HlcTimestamp(-1L, 0, "node-A") }
        assertFailsWith<IllegalArgumentException> { HlcTimestamp(1L, -1, "node-A") }
        assertFailsWith<IllegalArgumentException> { HlcTimestamp(1L, 0, "   ") }
    }

    @Test
    fun `wire format round trips with fixed width hex`() {
        val timestamp = HlcTimestamp(0x1A2B3C4D5E6FL, 0x1234ABCD, "pos-terminal-a")

        val wire = timestamp.toWireString()

        assertEquals("00001a2b3c4d5e6f-1234abcd-pos-terminal-a", wire)
        assertEquals(timestamp, HlcTimestamp.fromWireString(wire))
        assertFailsWith<IllegalArgumentException> { HlcTimestamp.fromWireString("not-a-timestamp") }
    }
}
