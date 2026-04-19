# Fulcrum First-Sync Performance Changes (Local Branch)

This document explains the performance-oriented source changes made in this branch, with specific emphasis on **initial block synchronization** behavior.

---

## 1) Batched UTXO Lookup in `Storage::addBlock` (MultiGet)

### Files changed

- `src/Storage.h`
- `src/Storage.cpp`

### What changed

1. Added a new helper:
   - `Storage::utxoGetManyFromDB(const std::vector<TXO> &txos)`
2. Reworked the spend-resolution part of `Storage::addBlock` so it:
   - pre-collects unresolved prevouts for block inputs,
   - calls `utxoGetManyFromDB(...)` once,
   - consumes the returned results in deterministic input order.

### Why this was changed

The old path did a DB read per input:

- `for each input -> utxoGetFromDB(...)`

During IBD, this runs continuously and at very high volume, so per-call overhead compounds:

- repeated key serialization
- repeated DB call setup/dispatch
- repeated internal lookup overhead per point read

By switching to a single `MultiGet` for many inputs:

- we reduce overhead per input,
- increase locality opportunities in RocksDB internals,
- and reduce CPU cycles spent in repeated request plumbing.

### What was sub-optimal before

The old behavior was correct but expensive:

- lots of tiny operations in one of the hottest loops in the codebase.
- especially costly for high-input historical blocks.

### What this should improve

- Lower total DB lookup overhead while applying blocks.
- Better first-sync throughput (especially in input-dense ranges).
- Lower per-block CPU overhead in the spend-resolution stage.

### Correctness and safety

Behavior is preserved:

- missing UTXO still throws the same spend-failure style error,
- inputs spent in the same block are still excluded from DB lookup,
- coinbase handling remains unchanged.

Defensive checks were added to prevent silent ordering mistakes:

- query-result index bounds check,
- final “all results consumed” check.

---

## 2) Pre-reserve `inputs` and `outputs` in `PreProcessedBlock::fill`

### File changed

- `src/BlockProc.cpp`

### What changed

Before appending vin/vout-derived entries, we now:

1. iterate block txs once to compute `totalIns` and `totalOuts`,
2. call:
   - `inputs.reserve(totalIns)`
   - `outputs.reserve(totalOuts)`

### Why this was changed

`PreProcessedBlock::fill` is executed for every downloaded block. Previously, `inputs` and `outputs` grew dynamically via repeated `push_back` with no up-front capacity hint. That can trigger multiple reallocations and vector data moves.

In long IBD runs, allocator churn and repeated memory movement are avoidable overhead.

### What was sub-optimal before

- dynamic growth of hot vectors,
- more allocator activity than necessary,
- avoidable data copies when vectors resize.

### What this should improve

- Fewer reallocations in preprocessing.
- Lower allocator pressure and reduced copy/move overhead.
- Better steady-state CPU behavior in block parsing.

### Correctness and safety

No logic or data model changes:

- only allocation strategy changed,
- resulting data is the same.

---

## 3) Fix backlog-throttle branch ordering bug in controller

### File changed

- `src/Controller.cpp`

### What changed

In `Controller::downloadTaskRecommendedThrottleTimeMsec(...)`, mainnet branch ordering was corrected:

- check `bnum > 550000` first,
- then `bnum > 150000`.

### Why this was changed

The prior order checked `>150000` first, making the `>550000` branch unreachable. That meant the stricter backlog threshold intended for deeper-chain/high-block-size scenarios would never activate.

### What was sub-optimal/wrong before

- a logic bug (unreachable condition),
- intended throttle behavior not actually applied.

### What this should improve

- Restores intended throttling behavior.
- Better control of in-memory block-result backlog under heavy download/processing skew.
- Reduced risk of excess memory pressure from overly permissive backlog on affected chains.

### Correctness and safety

- This is a behavior fix to match original intent.
- No API or storage format changes.

---

## Summary of expected first-sync impact

Most likely wins:

1. **UTXO batched lookup**: primary performance gain in hot spend-resolution path.
2. **Pre-reserve vectors**: moderate CPU/memory allocation efficiency gain.
3. **Throttle branch fix**: stability/correctness of backlog control (can indirectly improve throughput under memory pressure).

---

## Validation status

- Source edits completed and reviewed.
- Inline comments added at each changed location.
- Compile validation depends on local Qt/qmake tool availability in this environment.
