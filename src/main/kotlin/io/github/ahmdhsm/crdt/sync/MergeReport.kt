package io.github.ahmdhsm.crdt.sync

import io.github.ahmdhsm.crdt.model.LedgerSnapshot

/**
 * Observability result for a single [CausalMergeEngine.mergeRemoteBatch] call.
 *
 * [driftRejections] counts remote timestamps that failed the local HLC drift
 * check. Those events are still merged into the CRDT log: data convergence takes
 * precedence over local clock hygiene, so a skewed node cannot partition state.
 */
data class MergeReport(
    val received: Int,
    val accepted: Int,
    val duplicates: Int,
    val driftRejections: Int,
    val snapshot: LedgerSnapshot,
)
