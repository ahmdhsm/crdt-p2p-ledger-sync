# crdt-p2p-ledger-sync

![CI](https://github.com/ahmdhsm/crdt-p2p-ledger-sync/actions/workflows/ci.yml/badge.svg)

**Problem solved:** when disconnected POS nodes edit the same financial ledger, naive last-write-wins timestamps silently discard valid transactions, whereas this engine makes every node that observes the same causal events converge to the identical balance and entry state regardless of partition, retry, or delivery order.

## Architecture

```mermaid
flowchart LR
    A[Node A] --> E[CausalMergeEngine]
    B[Node B] --> E
    E --> H[HLC Ordering]
    H --> D[Deterministic Reducer]
    D --> S[Converged State]
```

Each node owns an event log, a [Hybrid Logical Clock](src/main/kotlin/io/github/ahmdhsm/crdt/clock/HybridLogicalClock.kt), and a `StateFlow<LedgerSnapshot>`. Local writes and remote batches become immutable `LedgerEvent`s keyed by `eventId`. `CausalMergeEngine.projectEvents` folds the totally ordered log into state; it never reads wall time or arrival order. The total order is `(physicalTimeMs, logicalCounter, nodeId)`, with `eventId` as a final tie-breaker.

Event types:

| Event | Semantics |
| --- | --- |
| `CreateEntry` | Establishes the initial amount; the earliest create in HLC order wins. |
| `AdjustDelta` | Commutative signed adjustment, including deltas that sort before their create. |
| `VoidEntry` | Irreversible tombstone; later creates and deltas are ignored. |

HLC wire format: `<16-hex-physical>-<8-hex-logical>-<nodeId>`, e.g. `0000019c53a4b100-00000002-pos-terminal-a`.

## Engineering Trade-Offs

- **Event-sourced deltas over LWW state overwrites.** A signed delta is commutative and associative, so two offline terminals can both adjust the same entry without either edit being lost. LWW overwrites one edit with a timestamp and makes the loss invisible to the balance. Replayable events also give an auditable causal history and let out-of-order deltas be folded into a later create.
- **Tombstone dominance over "unvoiding".** A void is a permanent, monotonic bit in the projected state. Allowing a delayed delta or duplicate create to clear it would resurrect voided money after reconciliation, which is unacceptable for financial audit. If a mistake is made, the corrective action is a new, explicitly audited event on a new entry, not a silent state flip.
- **Pure JVM/Kotlin isolation.** No Android SDK, UI framework, or platform IO is present. The sync core can be embedded in a mobile client, a POS terminal, or a server with the same semantics, and its determinism is testable on a plain JVM CI runner. Coroutine `Mutex`/`StateFlow` provide structured concurrency without tying the algorithm to a UI lifecycle.
- **Idempotent storage at the event boundary.** The in-memory store enforces uniqueness on `eventId`; a production store should do the same with a database constraint. Deduplication at this layer keeps the reducer simple and makes duplicate delivery a no-op rather than a double-count.
- **Clock drift rejects causality, not data.** An implausibly future remote timestamp is reported as a `driftRejections` counter and does not advance the local HLC, but the event is still merged. Otherwise a single skewed node would cause permanent state divergence between peers.

## Failure Modes & Recovery

| Failure mode | Detection | Recovery / invariant preserved |
| --- | --- | --- |
| Network partition | Peers stop exchanging event batches | Both nodes accept local writes into their own logs; on reconnect they exchange full ordered logs and converge. |
| Duplicate retries | `appendIfAbsent` returns `false`; `MergeReport.duplicates` increments | Event id is the idempotency key; no delta is applied twice. |
| Backward wall-clock skew | Wall time is behind the last HLC physical time | `now()` keeps the previous physical time and increments the logical counter, preserving monotonicity. |
| Excessive drift rejection | `updateFromRemote` returns `ClockDriftExceededException` | Local clock is left unchanged and the count is reported; the event is still merged so state converges. |
| Out-of-order packets | Events sorted by HLC before projection | The reducer is pure over sorted events; pre-create deltas are accumulated and tombstones dominate later deltas. |
| Concurrent conflicting edits | Same `entryId`, different `eventId`/`nodeId` | Deltas commute; first create wins; voids dominate; all nodes compute the same snapshot. |

## Build & Test

Requires JDK 17 (enforced by the Gradle toolchain). The Gradle wrapper pins the Gradle version.

```bash
./gradlew test   # Unit tests and the 1,000-operation convergence fuzz test
./gradlew run    # Two offline POS terminals reconcile shuffled, duplicated packets
./gradlew build  # Compile with allWarningsAsErrors + run the full test suite
```

## Sample CLI Output

Real output of `./gradlew run`:

```text
=== CRDT P2P Ledger Sync ===
Baseline replicated: evt-a-01 from pos-terminal-a
Generated offline events: A=2, B=3
Reconnecting with shuffled, duplicated batches...

Node A merge report: accepted=3, duplicates=4, driftRejections=0
Node B merge report: accepted=2, duplicates=4, driftRejections=0
Snapshots identical: true
Converged total balance: 750 minor units

  sale-0042 -> effective=0, voided=true (reason: A: customer voided sale)
  sale-0043 -> effective=750, voided=false
```

Key source locations:

- `src/main/kotlin/io/github/ahmdhsm/crdt/clock/` — HLC timestamp and clock
- `src/main/kotlin/io/github/ahmdhsm/crdt/model/` — events and projected state
- `src/main/kotlin/io/github/ahmdhsm/crdt/storage/` — idempotent event store
- `src/main/kotlin/io/github/ahmdhsm/crdt/sync/` — merge engine and pure reducer
- `src/main/kotlin/io/github/ahmdhsm/crdt/demo/` — runnable CLI simulation
