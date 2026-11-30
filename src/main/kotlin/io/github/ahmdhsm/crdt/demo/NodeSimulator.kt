package io.github.ahmdhsm.crdt.demo

import io.github.ahmdhsm.crdt.clock.HybridLogicalClock
import io.github.ahmdhsm.crdt.model.LedgerEvent
import io.github.ahmdhsm.crdt.sync.CausalMergeEngine
import kotlinx.coroutines.runBlocking
import kotlin.random.Random
import java.util.concurrent.atomic.AtomicLong

/** Deterministic CLI demonstration of offline, conflicting POS edits. */
fun main(): Unit = runBlocking {
    val wallA = AtomicLong(1_700_000_000_000L)
    val wallB = AtomicLong(1_700_000_000_000L)
    val terminalA = newTerminal("pos-terminal-a", wallA)
    val terminalB = newTerminal("pos-terminal-b", wallB)

    println("=== CRDT P2P Ledger Sync ===")

    val baseline = terminalA.recordCreate("evt-a-01", "sale-0042", 1_000L, "Offline sale - base")
    terminalB.mergeRemoteBatch(listOf(baseline))
    println("Baseline replicated: ${baseline.eventId} from pos-terminal-a\n")

    // Partition: both terminals generate their offline edits live through the HLC.
    val aOffline = listOf(
        terminalA.recordDelta("evt-a-02", "sale-0042", 350L, "A: item added"),
        terminalA.recordVoid("evt-a-03", "sale-0042", "A: customer voided sale"),
    )
    val bOffline = listOf(
        terminalB.recordDelta("evt-b-01", "sale-0042", 125L, "B: tip added"),
        terminalB.recordDelta("evt-b-02", "sale-0042", -25L, "B: discount applied"),
        terminalB.recordCreate("evt-b-03", "sale-0043", 750L, "B: second sale"),
    )

    println("Generated offline events: A=${aOffline.size}, B=${bOffline.size}")
    println("Reconnecting with shuffled, duplicated batches...\n")

    val aEvents = terminalA.exportAllEvents()
    val bEvents = terminalB.exportAllEvents()
    val reportA = terminalA.mergeRemoteBatch(packetFlow(bEvents, Random(42)))
    val reportB = terminalB.mergeRemoteBatch(packetFlow(aEvents, Random(99)))

    val stateA = terminalA.snapshot.value
    val stateB = terminalB.snapshot.value

    println("Node A merge report: accepted=${reportA.accepted}, duplicates=${reportA.duplicates}, driftRejections=${reportA.driftRejections}")
    println("Node B merge report: accepted=${reportB.accepted}, duplicates=${reportB.duplicates}, driftRejections=${reportB.driftRejections}")
    println("Snapshots identical: ${stateA == stateB}")
    println("Converged total balance: ${stateA.totalBalanceMinor} minor units\n")

    stateA.entries.forEach { (entryId, state) ->
        val reason = state.voidReason?.let { " (reason: $it)" }.orEmpty()
        println("  $entryId -> effective=${state.effectiveAmountMinor}, voided=${state.isVoided}$reason")
    }

    check(stateA == stateB) { "Demo nodes diverged; CRDT invariant violated" }
}

private fun newTerminal(nodeId: String, wallClock: AtomicLong): CausalMergeEngine = CausalMergeEngine(
    nodeId = nodeId,
    clock = HybridLogicalClock(nodeId = nodeId, wallClockProvider = { wallClock.getAndIncrement() }),
)

private fun packetFlow(events: List<LedgerEvent>, random: Random): List<LedgerEvent> = buildList {
    addAll(events.shuffled(random))
    repeat(3) { add(events.random(random)) }
    shuffle(random)
}
