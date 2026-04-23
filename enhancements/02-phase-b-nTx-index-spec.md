# Phase B: write per-block nTx index during ingest

**Status:** placeholder / deferred. Captured here so it doesn't get lost. Not blocking the snapshot fast-sync work in `01-snapshot-fast-sync-spec.md`.

## Problem

At `PHASE_B_READY`, RocksDB contains the `phase_b_txh:<txhash>` → `height` index (built by `Storage::ingestPhaseBTxHashHeightBatch`, see `src/Storage.cpp:4478`) plus the state flags. It does **not** contain per-block metadata like transaction counts.

Any downstream consumer that needs a `height → nTx` mapping — for example the PhaseC-HistoryIndexBuild history-index builder in the snapshot fast-sync pipeline — has to source that data from the `.paseg` segment files on disk, because `nTx` is only captured in Phase A's per-block frame (see `Controller.cpp:588` range — the payload format includes `nTx` as a `u32`).

This forces the fast-sync pipeline to do a pre-pass over all `.paseg` files just to build a small `(height → txNum0)` prefix-sum map. The data volume is tiny (~4 MB on BTC mainnet at H≈900k), but the extra file-I/O + segment-parsing code path is real maintenance cost for something Phase B already has in hand.

## Proposal

Teach Phase B's ingest path to write one additional row per block into the `meta` CF as it processes:

```
key   = "phase_b_nTx:" + BE-encoded(height u32)      // 16 bytes
value = LE-encoded(nTx u32)                           //  4 bytes
```

Total storage: ~20 bytes × 900k blocks ≈ 18 MB on mainnet. Negligible.

The write can piggyback on whichever batch Phase B already commits at the same cadence as the `phase_b_txh:*` rows — same WriteBatch, same fsync boundary, same crash-recovery guarantees.

## Downstream consumer simplification

Once this lands, PhaseC-HistoryIndexBuild (see `enhancements/01-snapshot-fast-sync-spec.md`) drops its `.paseg` pre-pass entirely:

```diff
- Pre-pass (tiny, local-disk):
-   Read nTx from each .paseg file → build (height → txNum0) map
+ Pre-pass (tiny, RocksDB-only):
+   Iterate phase_b_nTx:* rows in meta CF → build (height → txNum0) map
```

Same result, no file-I/O dependency, one fewer code path to maintain in the snapshot-fast-sync module.

## Lifecycle

- Rows are written during Phase B ingest.
- Rows are **retained through Phase C** (in both traditional and fast-sync modes). Even though the canonical `blkinfo` CF contains `(height → {txNum0, nTx})` after Phase C replay, keeping `phase_b_nTx:*` around is cheap insurance: any future rebuild scenario that starts from Phase-B-only state (e.g. DB corruption of `blkinfo`) can use it.
- Alternatively, rows can be deleted alongside `phase_b_txh:*` in the same atomic `DeleteRange` in PhaseC-ValidateAndCommit (or in traditional Phase C's end-of-replay cleanup) if the ~18 MB matters. Probably not worth the lifecycle complexity.

## Implementation sketch

In `src/Controller.cpp`'s Phase B ingest loop (search for `ingestPhaseBTxHashHeightBatch`), add a parallel batch write of `phase_b_nTx:<height>` → `nTx` for each block processed. `nTx` comes from the same `.paseg` frame payload that Phase B is already reading.

A single new helper on `Storage`:
```cpp
bool ingestPhaseBBlockNTxBatch(const std::vector<std::pair<BlockHeight, uint32_t>> &records,
                               QString *errorOut);
```
mirroring the existing `ingestPhaseBTxHashHeightBatch` shape and exclusivity-lock pattern.

## Non-goals

- Not adding any other per-block metadata (size, header, hash, etc.) to the `phase_b_*` prefix. Those all live in the appropriate canonical CFs after Phase C. Only `nTx` earns its keep here because of the specific txNum-assignment consumer.
- Not changing Phase A's `.paseg` format. `.paseg` remains the durable source-of-truth for Phase A recovery; this proposal is purely about duplicating one field into RocksDB for consumer convenience.
- Not changing `phase_b_txh:*` semantics or lifecycle.

## When to do this

After the snapshot fast-sync pipeline (spec 01) is landed and working. This change is small and strictly additive, but until there's a consumer that cares (PhaseC-HistoryIndexBuild), it's just overhead. Land 01's `.paseg` pre-pass first, observe it working, then come back and simplify by landing this.
