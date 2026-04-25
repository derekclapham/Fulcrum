# Progressive boot mode — architecture reference

**Audience:** Fulcrum maintainers, reviewers, contributors, and operators who want to understand the complete system in one read.
**Status:** live reference for the shipping implementation.
**Scope:** everything that Progressive boot mode touches — config, storage layout, runtime pipeline, failure handling, observability, and known limitations.

This document is self-contained. Reading it end-to-end gives you the whole picture without needing to chase other specs or commits. It favours concrete detail over architectural hand-waving; every claim about behaviour names the code that implements it.

---

## Table of contents

1. [Overview](#1-overview)
2. [High-level data flow](#2-high-level-data-flow)
3. [Phase A — canonical block capture](#3-phase-a--canonical-block-capture)
4. [Phase B — txhash → height index](#4-phase-b--txhash--height-index)
5. [Phase C — snapshot-based fast-sync](#5-phase-c--snapshot-based-fast-sync)
6. [Readiness contract](#6-readiness-contract)
7. [Reorg safety](#7-reorg-safety)
8. [Failure handling](#8-failure-handling)
9. [Storage layer tuning](#9-storage-layer-tuning)
10. [Configuration reference](#10-configuration-reference)
11. [Observability](#11-observability)
12. [Known limitations](#12-known-limitations)
13. [Testing](#13-testing)
14. [Glossary](#14-glossary)

---

## 1. Overview

### 1.1 Problem

A fresh Fulcrum install on mainnet has a very long time-to-usable window during which the server is effectively offline. Operators can't tell how long the sync has left, can't tell which phase they're in, and every crash or restart risks re-doing substantial work. The legacy (strict) path is a single monolithic replay-from-genesis: it either finishes or it doesn't, and there's no intermediate durable state.

### 1.2 Scope — this work is about initial sync only

**Everything in this document is about the one-time initial-sync window on a fresh Fulcrum install, after bitcoind's own IBD has completed.** The goal is to get from an empty datadir to `PHASE_C_READY` (the point at which Fulcrum can serve Electrum clients) as fast as possible, with durable checkpoints along the way so crashes don't cost progress.

Once `PHASE_C_READY` is set, progressive mode is done. The node returns to stock Fulcrum behaviour: following the tip via `addBlock()`, handling reorgs, serving Electrum protocol. **This document does not describe any changes to steady-state operation, because there aren't any.**

### 1.3 Solution

Progressive boot mode replaces the monolithic replay with three explicit, durable, restart-safe phases:

- **Phase A — canonical block capture.** Append-only streaming capture of raw block data + per-tx metadata into sharded segment files.
- **Phase B — txhash → height index.** External-sort pipeline that turns Phase A's segments into the `txhash2txnum` RocksDB column family.
- **Phase C — snapshot-based fast-sync.** Bootstraps the remaining on-disk state (`utxoset`, `headers`, `blkinfo`, `shist`, `txnum2txhash`) from bitcoind's own `dumptxoutset` snapshot plus `getblock verbosity=3` streaming, instead of replaying every block from genesis.

Each phase writes durable progress markers; restart after crash resumes from the last committed checkpoint rather than starting over. Only at `PHASE_C_READY` does the Electrum RPC server bind — clients never see a partially-indexed node. After that, normal Fulcrum serving takes over with no further changes from this work.

### 1.4 What stays unchanged

- **Strict mode is the default.** `progressive_boot_mode = strict` (default) preserves today's bit-for-bit behaviour. Every new code path is gated behind the progressive mode check. Operators who don't explicitly opt in see zero difference from current Fulcrum.
- **Steady-state serving.** Once PHASE_C_READY is set, Fulcrum behaves exactly like it does today — serving Electrum protocol, following the tip via `addBlock()`, handling reorgs, subscriptions, etc. Progressive mode is a boot-time concern only; nothing in steady-state operation is touched by this work.
- **Electrum protocol.** No protocol changes. No new method-level readiness gates. No client-visible difference once the server is bound.

### 1.5 What the user-facing operator switch looks like

```
progressive_boot_mode = progressive | strict     # default: strict
```

Operators who want the fast-sync path opt in explicitly with `progressive_boot_mode = progressive`. Everything else in the progressive pipeline has sensible defaults — opting in is the only required knob.

---

## 2. High-level data flow

```
            ┌─────────────────────────────────────────────────────────────────┐
            │                       bitcoind RPC                              │
            └─────────────────────────────────────────────────────────────────┘
                          │              │                │
            getblock/raw  │  dumptxoutset│   getblock v=3 │
                          ▼              ▼                ▼
        ┌─────────────────────┐ ┌────────────────┐ ┌────────────────────┐
        │  Phase A            │ │ /shared/       │ │ Phase C            │
        │  BlockCapture       │ │  utxo.dat      │ │ HistoryIndexBuild  │
        │                     │ │                │ │                    │
        │ raw block → decode  │ │ 165M UTXOs on  │ │ for each height,   │
        │ → pack frame        │ │ mainnet,       │ │ write headers DRA, │
        │ → append to         │ │ ~9 GB file     │ │ txNum DRA, blkinfo,│
        │ segment-shard-NN.   │ │                │ │ txhash2txnum,      │
        │ paseg               │ │                │ │ shist merge-ops    │
        └─────────┬───────────┘ └───────┬────────┘ └──────────┬─────────┘
                  │                     │                     │
                  │ (.paseg files)      │ (snapshot file)     │ (RocksDB writes)
                  │                     │                     │
                  ▼                     │                     │
        ┌─────────────────────┐         │                     │
        │  Phase B            │         │                     │
        │  TxhashIndex        │         │                     │
        │                     │         │                     │
        │ tx-hash rows from   │         │                     │
        │ .paseg → shard by   │         │                     │
        │ hash prefix →       │         │                     │
        │ sort → spill runs   │         │                     │
        │ → merge → bulk      │         │                     │
        │ ingest into         │         │                     │
        │ txhash2txnum        │         │                     │
        └─────────┬───────────┘         │                     │
                  │                     │                     │
                  │   PHASE_B_READY     │                     │
                  └────────┬────────────┘                     │
                           ▼                                  │
                  ┌─────────────────────┐                     │
                  │  Phase C            │                     │
                  │  SnapshotAcquisition│                     │
                  │  (dumptxoutset)     │                     │
                  └──────────┬──────────┘                     │
                             │                                │
                             └─────────┬──────────────────────┘
                                       ▼
                           ┌─────────────────────┐
                           │  Phase C            │
                           │  UtxoBulkLoad       │
                           │                     │
                           │ stream snapshot →   │
                           │ resolve txhash via  │
                           │ txhash2txnum CF →   │
                           │ write utxoset +     │
                           │ shunspent + utxoCt  │
                           └──────────┬──────────┘
                                      ▼
                           ┌─────────────────────┐
                           │  Phase C            │
                           │  ValidateAndCommit  │
                           │                     │
                           │ getblockheader      │
                           │ recheck on snapshot │
                           │ base → atomic       │
                           │ PHASE_C_READY flip  │
                           └──────────┬──────────┘
                                      ▼
                           ┌─────────────────────┐
                           │  Phase C            │
                           │  TipCatchup         │
                           │  (addBlock() loop)  │
                           └──────────┬──────────┘
                                      ▼
                            RPC server binds
                            Normal Fulcrum operation
                            (unchanged by this work)
```

Key sequencing points:

- **Phase A can run concurrently with block download.** In progressive mode, each raw block received from bitcoind feeds *both* the normal block-download path (temporarily disabled for DB writes — see §3.3) *and* the Phase A capture pipeline.
- **Phase B cannot start until Phase A has captured the target height range.** Phase B reads `.paseg` files Phase A wrote.
- **Phase C's SnapshotAcquisition starts as soon as `PHASE_B_READY` is set.** It doesn't wait for any Phase A post-processing.
- **Phase C's HistoryIndexBuild reads Phase A's `.paseg` files for one specific field only:** the per-height `nTx` (transaction count). That's how we build the `(height → txNum0)` prefix-sum map without re-scanning blocks.
- **Phase C's UtxoBulkLoad requires HistoryIndexBuild completed** because it needs `txhash2txnum` populated to resolve each UTXO's creating-tx's `txNum`.
- **ValidateAndCommit is the atomic transition point.** Before this writes, `PHASE_C_READY` is unset; after, it's set and the server binds.

---

## 3. Phase A — canonical block capture

### 3.1 Goal

Capture every block's metadata (header, tx hashes, coarse counters) to durable on-disk segment files as fast as bitcoind + our disk can feed them, without touching the main RocksDB write path. This is the fastest possible ingest of raw chain material; it's bounded by bitcoind RPC + sustained sequential write bandwidth.

Phase A does **not** build any indexes. It does **not** populate RocksDB column families. It just captures raw-ish material in a format Phase B and Phase C can read efficiently.

### 3.2 On-disk format: `.paseg` segment files

Segment files live under `{datadir}/phase_a_segments/`. Two naming variants are supported:

- **Rotation-style**: `segment-NNNNNN.paseg` — rotation index monotonically increments.
- **Shard-style**: `segment-shard-NN.paseg` — one file per logical shard. Shard count derived from effective `worker_threads` by default (capped at 16), override via `phase_a_shards`.

Both variants use the same frame format. Readers enumerate both patterns.

**Frame format** (little-endian, 16-byte header + variable payload):

```
offset  size  field
 0      4     magic (0x50414631 "PAF1")
 4      4     payload_size (uint32)
 8      4     payload_crc32 (IEEE CRC32 over payload only — reader skips)
12      4     frame_version (== 1)
16      ...   payload
```

**Payload format** (little-endian, inside `payload_size` bytes):

```
offset  size       field
 0      4          payload_version (== 1)
 4      8          height (uint64)
12      8          size_bytes (raw block size)
20      8          estimated_size_bytes (internal)
28      4          nTx
32      4          nIns
36      4          nOuts
40      4          nSH  (script-hash count; unused by readers)
44      4          headerLen (80 for BTC)
48      32         blockHash (big-endian display form — BTC::Hash2ByteArrayRev)
80      headerLen  raw block header bytes
80+L    nTx*32     tx-hash list (reversed form, one per tx)
```

The frame is self-describing and bit-for-bit reproducible. The reader validates `magic`, `frame_version`, and `payload_version`; it does NOT validate the CRC32 (full validation would require reading every byte of every payload, ~45 GB on mainnet). Operators wanting bit-rot defence should hash the file separately.

### 3.3 Streaming pipeline

Phase A is a four-stage pipeline with bounded queues between stages. All stages run concurrently; backpressure flows from flush → pack → decode → fetch.

```
┌───────────┐   ┌────────┐   ┌────────┐   ┌──────────┐
│ Fetch     │──▶│ Decode │──▶│ Pack   │──▶│ Flush    │
│           │   │        │   │        │   │          │
│ bitcoind  │   │ parse  │   │ build  │   │ append   │
│ getblock  │   │ raw →  │   │ PAF1   │   │ to shard │
│ raw bytes │   │ CBlock │   │ frame  │   │ writer   │
└───────────┘   └────────┘   └────────┘   └──────────┘
    ▲                                          │
    └────── adaptive backpressure ─────────────┘
```

**Fetch.** Submits `getblock <hash> 0` RPC to bitcoind. Multiple in-flight fetches (up to `phase_a_inflight`, default 256). When `progressive_boot_mode = progressive` and `PHASE_A_READY` is not yet set, the block-download path skips the normal `storage->addBlock()` call and instead feeds raw bytes to the Phase A pipeline via `putPhaseABlock`.

**Decode.** Parses raw bytes into a `CBlock`, computes tx hashes, builds tx-hash list. Runs on worker threads; reusable thread-local scratch buffers avoid allocator churn on the hot path.

**Pack.** Builds a PAF1 frame payload from the decoded block: header bytes, coarse counters, tx-hash list. Compute CRC over payload. Return the fully-assembled frame bytes.

**Flush.** Single-writer per shard (`segment-shard-NN.paseg`). Appends the frame, counts bytes toward a periodic flush threshold (`kPhaseAFlushEveryBytes`, 32 MiB), and fsyncs the active segment on manifest-checkpoint boundaries.

### 3.4 Adaptive backpressure

Phase A's throughput is highly sensitive to two latency signals:

- **Append latency** — how long a flush takes. A proxy for disk bandwidth saturation.
- **Decode latency** — how long block decoding takes per block. A proxy for CPU contention.

Both are tracked as exponentially-weighted moving averages (EWMA, α = 0.20). Every `kPhaseAAdaptiveAdjustEveryNCompletions` completions, the controller decides:

- **High pressure** (append EWMA ≥ `flush_high_msec` OR queue size ≥ 95% of target OR queued bytes ≥ high watermark): decrement in-flight target by 1.
- **Low pressure** (append EWMA ≤ `flush_low_msec` AND queue ≤ 50% target AND queued bytes ≤ low watermark): increment in-flight target by 1.
- **Normal**: no change.

The in-flight target is clamped to `[phase_a_inflight_min, phase_a_inflight]` (default `[14, 256]`). Changes are also reflected into `phaseAAdaptiveBacklogCap` and `phaseAAdaptiveExtraThrottleMsec` atomics consumed by the downloader's throttle hook — so when flush is lagging, the downloader also slows its request cadence.

Every 10,000 blocks (or on a target change) the controller emits a debug line:

```
[A-BlockCapture] adaptive inflight: target=245, min=14, max=256, pending=4, queued_bytes=0, append_ewma_msec=47.48, decode_ewma_msec=35.40, pressure_level=2
```

Pressure levels: 0 = low (target increasing), 1 = normal, 2 = high (target decreasing).

### 3.5 Crash recovery

On startup, if `PHASE_A_READY` is NOT set and any `.paseg` files exist, Phase A runs a recovery pass:

1. Enumerate all `segment-*.paseg` files.
2. For each file, walk frame-by-frame from byte 0, validating `magic` and `frame_version`.
3. The last successfully-validated frame defines the durable tail; bytes after it are treated as torn writes and truncated.
4. If a file's very first frame is corrupt, the file is discarded entirely (indicates a zero-length rollover that never completed).
5. Compute the union of per-height coverage across all files → derives a contiguous `phase_a_checkpoint_height`.
6. Persist the recovered checkpoint to `{datadir}/phase_manifest.json`.

Invariants maintained:

- **Idempotent recovery.** Running recovery twice on the same on-disk state yields the same checkpoint.
- **Order-invariant.** Recovery from shard files presented in any enumeration order yields the same checkpoint.
- **Gap-aware.** A gap in captured heights (some height missing between others) is surfaced rather than silently fast-forwarded past.
- **Post-recovery block download resumes from the recovered checkpoint**, not from the last observed in-memory height.

The test suite `phasea_recovery_checkpoint` (in `src/tests/Controller_phasea_recovery_tests.cpp`) exercises partial-tail crashes, CRC corruption, multi-segment rollover, deliberate gaps, and mid-run shard-count reconfiguration.

### 3.6 Transition: PHASE_A_READY

`PHASE_A_READY` is set when the capture loop has reached the block-download end-of-run state AND the checkpoint has been durably committed to `phase_manifest.json`. At this point:

- The capture loop stops.
- Phase B startup bootstrap is triggered (inside the same Controller).
- If operators are polling the `/progress` endpoint they see `PHASE_A_READY: true` in the `phase_markers` map.

Once set, `PHASE_A_READY` is never unset except by a full `performFastSyncCrashWipe` (hard crash recovery path — see §8.2).

---

## 4. Phase B — txhash → height index

### 4.1 Goal

Build the `txhash2txnum` RocksDB column family from Phase A's captured tx-hash data. This is the reverse index Electrum clients need for `blockchain.transaction.get` etc.

Phase B is the dominant wall-clock phase on many mainnet hosts. A naive approach (one RocksDB put per tx-hash) collapses under random-write amplification. The pipeline is explicitly designed to turn random writes into sequential ones.

### 4.2 Pipeline

```
[B-Recovery] ─ bootstrap + reconcile previous progress
    │
    ▼
[B-RunGen]   ─ read .paseg tx-hash payloads
             ─ shard by hash prefix (configurable, default 64 shards)
             ─ accumulate in per-shard in-memory buffers
             ─ sort on flush
             ─ spill sorted run to phase_b_runs/run-shard-NN-<seq>.pbrun
    │
    ▼
[B-ShardMerge] ─ k-way merge of per-shard runs
               ─ emit deterministic merged output per shard
               ─ phase_b_merged/merged-shard-NN.pbmrun
    │
    ▼
[B-BulkIngest] ─ for each merged shard file:
                   for each batch of K records:
                     build RocksDB WriteBatch
                     apply to txhash2txnum CF
                     advance durable ingest cursor
                     throttle on compaction pressure
    │
    ▼
PHASE_B_READY
```

### 4.3 On-disk files

- `phase_b_runs/run-shard-NN-SSS.pbrun` — per-shard sorted runs produced during RunGen.
- `phase_b_merged/merged-shard-NN.pbmrun` — one merged output per shard after ShardMerge.
- `phase_b_run_manifest.json` — durable run-generation progress (which source files have been processed, how many records, current shard).
- `phase_b_merge_manifest.json` — durable merge progress (which shards have been merged, record counts).
- `phase_b_ingest_manifest.json` — durable ingest progress (completed shards list, total ingested records).
- `phase_b_manifest.json` — aggregate Phase B state, visible in operator-facing status.

All these are deleted by default after PHASE_B_READY is set (or retained via `keep_phase_build_artifacts = true` for debugging).

### 4.4 Compaction-aware ingest throttle

The bulk-ingest step is the single biggest cause of RocksDB compaction backlog if run naively. Every `kPhaseBIngestProgressInterval` batches (default 32), the controller samples:

- `pending_compaction_bytes` property
- L0 file count
- in-progress flush / write-stop flags

If any are high, the ingest loop:

1. Sleeps for a bounded interval (adaptive, up to ~200 ms).
2. Reduces the next batch size to let compaction catch up.

If all are low, batch size grows back toward the configured target (`phase_b_ingest_batch_records`).

Startup logs include total throttle events so operators can see how much time compaction took away from raw ingest. Controls: `phase_b_compaction_throttle` option (7 = most aggressive, 3 = most lenient, 0 = disabled).

### 4.5 Transition: PHASE_B_READY

`PHASE_B_READY` is set when bulk-ingest has committed all shards. The transition writes both:

- The RocksDB meta-CF marker (persistent, consulted on restart).
- The JSON manifest state (operator-facing, visible via `/progress`).

The existing legacy auto-flip of PHASE_B_READY in `StateMachine::process_End` is explicitly skipped in progressive mode — Phase B owns readiness semantics.

### 4.6 Post-PHASE_B_READY hardening

A class of issues surfaced during development where post-PHASE_B_READY startup paths assumed state that Phase B hadn't actually built yet. Fixed:

- **PeerMgr startup** no longer fails with "cannot be started until we have a valid genesis hash" if Phase B finished but Phase C hasn't.
- **txnum2txhash lookups** during startup are gated by readiness; if the DRA isn't populated they return `std::nullopt` cleanly instead of surfacing RocksDB out-of-range errors.
- **"Phase A capture already at tip" log messages** are rate-limited and state-aware: one transition log + periodic summaries, not a stream of identical lines every few seconds.

These are called out in the project's Definition-of-Done (see §13) — they're must-pass conditions for any release.

---

## 5. Phase C — snapshot-based fast-sync

### 5.1 The pivot from strict replay

The legacy Phase C approach is to replay every block from genesis and compute the UTXO set deterministically. On mainnet (~950k blocks, ~1.3B transactions) this runs for many hours on even high-end hardware. It's CPU-bound on input decoding and RocksDB-bound on UTXO CF writes.

Progressive Phase C replaces the "replay to build UTXO set" step with **loading bitcoin-core's own UTXO set snapshot**. Bitcoin Core 25+ exposes `dumptxoutset` which produces a streaming binary file of every UTXO in the current chainstate; that's the same thing the existing assumeutxo machinery uses for fast sync.

Concretely: the UTXO set takes ~9 GB on mainnet and streams into Fulcrum in ~15 min on good hardware, vs. many hours for per-block replay. The history index (`txhash2txnum`, `txnum2txhash`, `blkinfo`, `shist`, `headers`) is rebuilt separately via `getblock verbosity=3` streaming — this is unavoidable because the snapshot doesn't carry any history state. But this rebuild path is much faster than strict replay because it bypasses per-block UTXO validation (bitcoind already did that).

### 5.2 Pipeline sub-steps

Phase C breaks into five named sub-steps, executed in this order:

1. **`[C-SnapshotAcquisition]`** — acquire the `utxo.dat` file from bitcoind via `dumptxoutset` RPC.
2. **`[C-HistoryIndexBuild]`** — stream per-block data from bitcoind; write `headers`, `blkinfo`, `txhash2txnum`, `txnum2txhash`, and `shist` merge-ops.
3. **`[C-UtxoBulkLoad]`** — stream `utxo.dat` into the `utxoset` and `shunspent` CFs.
4. **`[C-ValidateAndCommit]`** — reorg re-check + atomic `PHASE_C_READY` flip.
5. **`[C-TipCatchup]`** — standard `addBlock()` loop for `[snapshot_height+1, current_tip]`.

The pipeline is orchestrated by `Controller::runPhaseCFastPipeline` → `runPhaseCFastPipelineWithPath` and driven by the Qt event loop with async RPC callbacks. No thread per sub-step; they execute in dependency order on the Controller thread with async RPC-response-driven progression.

### 5.3 PhaseC-SnapshotAcquisition

**Goal:** produce a valid `utxo.dat` on a filesystem both Fulcrum and bitcoind can see.

**Behaviour:**

- If `fastsync_snapshot_path` is set, assume the operator pre-arranged the file and skip to SnapshotValidation.
- Otherwise (the common "install and it works" path), fire `dumptxoutset` RPC against bitcoind.
  - If `fastsync_tip_offset > 0` (default 100): first call `getblockcount` to get current tip, compute `target = tip - offset`, and invoke `dumptxoutset <path> "rollback" {"rollback": target}`. This anchors the snapshot N blocks below live tip — see §7.1 for rationale.
  - If `fastsync_tip_offset == 0`: invoke `dumptxoutset <path> "latest"` (anchor at current tip).
- When the RPC completes, atomically rename `utxo.dat.partial` → `utxo.dat`.
- Validate the snapshot header (magic bytes, version, network = expected chain).
- Resolve the snapshot base block's height via `getblockheader <base_hash>`.
- Compute the supplementalNTx gap-fill set if needed (see §5.7).
- Seed `fastSyncState` with `snapshotPath`, `snapshotHeight`, `snapshotBaseBlockHash`.
- Launch `FastHistoryIndexBuilder` (next sub-step).

**Rollback refusal fallback:** if `dumptxoutset rollback` is refused by bitcoind (returns an error containing "roll back" or "target block" or "after current tip"), `onDumpError` classifies the failure as rollback-specific and **soft-falls-back** to `dumptxoutset latest` — logs a prominent warning naming the failure but proceeds with fast-sync anchored at live tip. The pipeline completes normally; the operator just loses the safety buffer. See §12.1 for the testnet4-specific instance of this.

**Version gate:** requires Bitcoin Core ≥ v25. Older bitcoind versions lack the `type` argument on `dumptxoutset` and also lack `getblock verbosity=3` which PhaseC-HistoryIndexBuild depends on.

### 5.4 PhaseC-HistoryIndexBuild

**Goal:** populate `headers`, `blkinfo`, `txhash2txnum`, `txnum2txhash`, and `shist` for every height in `[0, endHeight]`. Implemented by class `FastHistoryIndexBuilder`.

**Pre-pass — build the (height → txNum0) map:**

The builder first reads Phase A's `.paseg` files via `PhaseASegmentReader::buildTxNum0PrefixSum`. For each frame it extracts `(height, nTx, blockHash)`:

- `nTxByHeight[h] = m.nTx` — last-writer-wins (duplicate height writes resolve to the most recent frame).
- `blockHashByHeight[h] = m.blockHash` — same semantics.
- Cumulative `txNum0ByHeight[h+1] = txNum0ByHeight[h] + nTxByHeight[h]`.

On mainnet ~950k heights × 4 bytes = ~3.5 MB for nTx, plus ~30 MB for hashes. Negligible.

**Reorg pre-flight check:**

Before any main-scan fetches go out, the builder fires `getblockheader <snapshotBaseHash>` against bitcoind. If `confirmations < 0` (orphan), the prefix-sum is stale for the reorged range and the builder triggers reorg recovery (see §7.3). If `confirmations >= 0`, canonical; main scan proceeds.

**Main scan:**

For each height `h` in `[0, endHeight]`, the builder pumps an RPC chain:

1. `getblockhash(h)` → `hash`
2. `getblock(hash, 3)` → `ParsedBlock` (via `BlockScanner::parseGetBlockV3`)

Up to `fastsync_shist_workers` chains in flight (default 8). Responses arrive out of order, get parked in a reorder buffer keyed by height, and drain in strict ascending order to a single writer. Batch sizes cap at `kBatchBlockThreshold` (100 blocks) or `kBatchByteThreshold` (32 MiB), whichever comes first.

The writer (`Storage::applyFastSyncBlock`) invariant-checks that the DRA record counts match the expected `(height, txNum0)` — a mismatch fires the guard described in §7.2.

**What the writer populates per block:**

| CF | What's written |
|---|---|
| headers (DRA) | the 80-byte block header |
| txnum2txhash (DRA) | one 32-byte tx hash per tx, in block order |
| txhash2txnum | inverse index via `TxHash2TxNumMgr::insertForBlock` |
| blkinfo | `(txNum0, nTx)` per height |
| shist | one merge-op per touched `hashX`, value = sorted `std::vector<TxNum>` |

Note that `utxoset` and `shunspent` are **NOT** populated here. They come from UtxoBulkLoad.

**Completion:** when the last block's batch commits, `Storage::finalizeFastSync` runs a consistency check (DRA record counts, blkInfos cache reload, txNumNext update) and the HistoryIndexBuild step completes. On success it emits `finished(true, "")`; the Controller proceeds to UtxoBulkLoad.

### 5.5 PhaseC-UtxoBulkLoad

**Goal:** stream the `utxo.dat` snapshot into `utxoset` and `shunspent` CFs, with `utxoCount` persisted to meta. Implemented by `Storage::bulkLoadUtxosFromSnapshot` driven by `CoreUtxoSetReader::Reader`.

**Pre-flight reorg check:**

Before starting the ~15 min bulk-load burn, fire `getblockheader <snapshotBaseHash>` again. This catches reorgs that occurred between PhaseC-HistoryIndexBuild completion and now. On orphan: route through the crash-wipe escape hatch (see §8.3) instead of wasting UtxoBulkLoad time on a stale snapshot.

**Loader:**

- The `Reader` class parses the Core dumptxoutset v2 format: `u-t-x-o-\xff` magic + version + block hash + nChainTx + per-UTXO records `(txid, outN, amount, scriptPubKey, height, isCoinbase)`.
- For each UTXO record, resolve its txid to a `TxNum` via `txhash2txnum` CF (populated by the just-completed HistoryIndexBuild).
- Build `TXOInfo` and append to the current WriteBatch.
- Every ~1M UTXOs or ~250 MiB of batch, commit with `disableWAL=true` (recovery is driven by our manifest, not RocksDB's WAL).
- Track `utxoCount` for persistence to meta CF via `saveUtxoCt`.

**Progress:** emits a structured progress ping every N UTXOs (approx every 2 seconds), formatted:

```
[C-UtxoBulkLoad] 13350000 / 14028338 coins, 95.2%, 52.2 kUTXOs/sec, 59.7 MB/min
```

**Failure routing:** if any UTXO fails to resolve via `txhash2txnum`, or any other bulk-load invariant trips, `runFastC2UtxoBulkLoad` returns false. Almost always this indicates a reorg orphaned the snapshot base AFTER HistoryIndexBuild wrote its canonical tx hashes — so the failure is routed through `abortAndExitForCrashWipe` (see §8.3) rather than the usual "silent fallback to strict replay" path.

### 5.6 PhaseC-ValidateAndCommit

**Goal:** final reorg re-check + atomic `PHASE_C_READY` flip.

**Sequence:**

1. Log `"[C-ValidateAndCommit] post-check: verifying snapshot base block <hash> is still in the main chain ..."`.
2. Fire `getblockheader <snapshotBaseHash>`.
3. On `confirmations < 0`: route through `abortAndExitForCrashWipe`. Snapshot got orphaned during the ~15 min UtxoBulkLoad window; DB reflects a dead chain. See §8.3.
4. On `confirmations >= 0`: call `Storage::commitFastSyncReady`, which performs a single atomic RocksDB `WriteBatch`:
   - Set `PHASE_C_READY = true` in meta CF.
   - `DeleteRange` over the temp `phase_b_txh:*` key range (Phase B's throwaway index).
   - Clear the `FAST_SYNC_IN_PROGRESS` marker.

Either all three land or none do. If Fulcrum crashes mid-commit, startup sees `PHASE_C_READY` still unset, `phase_b_txh` intact, marker still set — the operator can restart (crash-wipe picks up from the marker) and the pipeline re-runs cleanly.

5. Clear the retry sidecar (`.fast_sync_retry_count`) on success.
6. Trigger `cleanupAfterPhaseCReady` to delete build artifacts (see §9.5).
7. Emit `"[C] snapshot fast-sync complete: PHASE_C_READY set at height <N>"`.

### 5.7 PhaseC-TipCatchup

**Goal:** close the gap from `snapshot_height` to `current_tip` using standard block-by-block replay.

This is NOT new code — it's the existing strict-replay `addBlock()` loop, which has full reorg-detection machinery via `undoLatestBlock()`. Progressive mode just hands control back to the regular state machine after PHASE_C_READY is set.

Wall-clock cost depends on how many blocks accumulated during the earlier phases:

- With `fastsync_tip_offset = 100` (default): the buffer is always at least 100 blocks. On mainnet at ~10 min block times, that's ~16-17 hours of blocks to replay ≈ 5-30 min of catch-up depending on hardware.
- During the Phase A + B + C window bitcoind usually advances another few dozen blocks — these also come through TipCatchup.

### 5.8 Stage 2 auto-dump race handling

There's a race window inside PhaseC-SnapshotAcquisition: Phase A finished capturing at height M, the Controller calls `dumptxoutset`, and bitcoind may advance during the dump so the resulting snapshot is anchored at N > M. This is normal, not a failure mode — but PhaseC-HistoryIndexBuild's pre-pass won't find `nTx` for heights `(M, N]` in `.paseg`.

Handled via **supplementalNTx gap-fill**: the Controller fetches `getblock verbosity=1` for each height in `(M, N]` (which returns just the tx count, cheap), builds a `std::map<uint32_t, uint32_t>`, and passes it to `launchFastC3Builder`. The builder's pre-pass then stitches the supplementalNTx values onto the end of the prefix-sum.

If any supplemental height fetch fails, the builder can't proceed — surface the error and fall back.

---

## 6. Readiness contract

### 6.1 Durable markers

Three markers in the RocksDB meta CF:

| Marker | Set by | Cleared by |
|---|---|---|
| `PHASE_A_READY` | Phase A capture loop on reaching download end-of-run + durable checkpoint commit | `performFastSyncCrashWipe` (hard crash recovery only) |
| `PHASE_B_READY` | Phase B bulk-ingest final commit | `performFastSyncCrashWipe` |
| `PHASE_C_READY` | `commitFastSyncReady` atomic batch (fast-sync path) OR strict replay's own commit (strict path) | Deep reorg rewind that crosses the Phase C checkpoint window |

Each marker is queryable via `Storage::isPhaseAReady()`, `isPhaseBReady()`, `isPhaseCReady()`.

### 6.2 Server bind gate

The Electrum RPC server binds only at `PHASE_C_READY` in progressive mode. Before that, no TCP listener exists on `tcp=`/`ssl=` ports — clients connecting pre-bind get TCP refused, not a partial-response error.

This is a **deliberate design choice**: no per-method gate. By the time a client opens a connection, every Electrum method is fully answerable. There's no "partial readiness" window where some methods work and some don't.

### 6.3 `FAST_SYNC_IN_PROGRESS` marker

An additional boolean marker in meta CF, separate from the three readiness markers:

- Stamped by `launchFastC3Builder` immediately before starting PhaseC-HistoryIndexBuild.
- Cleared atomically by `commitFastSyncReady` on success.
- Inspected by `performFastSyncCrashWipe` on every boot.

If the marker is set at boot, a previous fast-sync crashed or was killed mid-write. The crash-wipe path (§8.2) auto-wipes partial fast-sync state and retries once.

### 6.4 `/progress` HTTP endpoint

Available immediately on the stats interface (`stats = <host:port>` in fulcrum config), independent of the server bind gate. Returns a JSON blob:

```json
{
  "mode": "progressive",
  "phase": "PhaseC-HistoryIndexBuild",
  "phase_complete": false,
  "current_height": 170000,
  "daemon_height": 870000,
  "pct": 19.54,
  "phase_markers": {
    "PHASE_A_READY": true,
    "PHASE_B_READY": true,
    "PHASE_C_READY": false
  }
}
```

Fields:

- `mode`: `progressive` or `strict`.
- `phase`: the currently-active pipeline sub-step (e.g., `PhaseA-BlockCapture`, `PhaseB-BulkIngest`, `PhaseC-HistoryIndexBuild`). One of the canonical names listed in §11.1.
- `phase_complete`: true once the CURRENT phase has set its marker.
- `current_height`: block height most recently processed.
- `daemon_height`: bitcoind's tip from the Controller's most recent probe.
- `pct`: `current_height / daemon_height × 100`.
- `phase_markers`: snapshot of the three durable readiness markers.

Useful for operator monitoring, healthchecks, and dashboards.

---

## 7. Reorg safety

Three layered guardrails defend against chain reorgs orphaning the snapshot base during the ~30-60 min Phase B+C window on mainnet:

### 7.1 `fastsync_tip_offset` — anchor below live tip

Default **100 blocks**. Controller calls `getblockcount` to get current tip, computes `target = tip - offset`, and issues `dumptxoutset rollback <target>` instead of `latest`. The snapshot is then anchored in the deeply-confirmed zone (~17 hours deep on mainnet) where reorgs are essentially nonexistent (Bitcoin mainnet's deepest post-2014 reorg is 6 blocks).

Cost:

- bitcoind reverse-applies N blocks to produce the snapshot. For N=100 on mainnet this is ~10-30 s of extra bitcoind work; other RPCs are briefly blocked during the rollback window.
- Strict replay catches up the last 100 blocks after PHASE_C_READY (~5-30 min on mainnet, seconds on testnets).

Benefit:

- Eliminates ~99% of reorg-caused Phase C failure modes on mainnet.
- Reduces the pre-flight / recovery paths (§7.2, §7.3) to defence-in-depth rather than first-line-of-defence.

Verified working on bitcoin-core v30 mainnet (tested depth 10 at height 946393 — wrote 165M UTXOs in ~11 min). Known broken on testnet4 (see §12.1) — soft-fallback handles it.

### 7.2 Pre-flight + post-flight reorg checks

Three `getblockheader` probes surround the long write windows:

1. **Before HistoryIndexBuild main scan starts**: checks snapshot base hash is canonical. Orphan → recovery (§7.3) or sad-path exit.
2. **Before UtxoBulkLoad starts**: re-checks snapshot base. Orphan → sad-path exit. Catches reorgs that occurred during HistoryIndexBuild (~18-25 min on mainnet).
3. **After UtxoBulkLoad completes, before commit**: final re-check. Orphan → sad-path exit. Catches reorgs during the UtxoBulkLoad window (~15 min).

The `applyFastSyncBlock` writer guard is a fourth layer: if a reorg-induced mid-scan nTx mismatch trips the `nTxNumsDRA expected X, got Y` invariant, the builder aborts and the Controller classifies the failure as reorg-caused (by substring match on the error message).

### 7.3 Phase A tip catch-up recovery

When pre-flight detects an orphaned snapshot base, the builder doesn't immediately give up — it attempts in-memory recovery:

1. **Split search.** Binary-walk backwards through `.paseg`'s per-height hashes, firing `getblockheader <hash>` on each. First height with `confirmations ≥ 0` is the canonical split point. Capped at 100 blocks deep (`kReorgRecoveryDepthCap`).
2. **Canonical capture.** For each height in `(splitH, endHeight]`, fetch `getblockhash + getblock v=1` and capture canonical `(nTx, hash)`. Four in-flight pairs (`kReorgCaptureInFlight`).
3. **Prefix-sum patch.** Rewrite `txNum0ByHeight[splitH+1..endHeight]` using canonical nTx values. Patches in place, no disk writes.
4. **Resume main scan.** Pump fetches normally with the corrected prefix-sum.

Retry budget: **1 attempt** (`kMaxReorgRecoveryAttempts`). A second failed recovery is strong evidence the chain is actively thrashing — strict-fallback is the right call at that point, so the second attempt trips sad-path exit.

If recovery succeeds, the user gets a normal fast-sync completion with just a few extra RPCs and a loud log banner. If recovery fails (depth cap exceeded, bitcoind error, retry budget exhausted), the path falls through to `abortAndExitForCrashWipe`.

---

## 8. Failure handling

### 8.1 Graceful fallback to strict replay

For non-reorg failures during Phase C (RPC transport errors, disk issues, OOM, bitcoind shutdown, etc.), the Controller's fallback path is:

1. `fastC3Builder.reset()` — tear down the builder.
2. `restoreNormalWriteMode()` — revert RocksDB write-heavy tuning.
3. `fastSyncPipelineActive = false` — release the orchestration interlock.
4. `runPhaseCProgressivePipeline(trigger)` — hand off to traditional strict replay.

Strict replay resumes from wherever Phase B left off (checkpoint in `phase_b_manifest.json`) and processes blocks one at a time via `addBlock`. This eventually reaches `PHASE_C_READY` the slow way.

### 8.2 Crash-wipe path (hard-crash recovery)

If Fulcrum is killed mid-fast-sync (SIGKILL, power loss, OOM-killer), the partial writes to `headersDRA`, `txNumsDRA`, `blkinfo`, etc., leave the DB in a half-consistent state that the strict-replay fallback can't safely unwind. On restart:

1. Startup queries `Storage::isFastSyncInProgress()`. If false, proceed normally.
2. If true, consult `.fast_sync_retry_count` sidecar (lives OUTSIDE the wipe radius so it survives the wipe).
3. If retry count ≥ 1: abort with an actionable operator message (manually wipe datadir, or switch to strict mode). Prevents infinite wipe loops.
4. If retry count < 1: call `performFastSyncCrashWipe`:
   - Close storage.
   - Remove `fulc2_db/` directory.
   - Remove `phase_a_segments/`.
   - Remove `phase_b_runs/`, `phase_b_merged/`.
   - Remove phase manifests (`phase_manifest.json`, `phase_b_manifest.json`, `phase_c_manifest.json`).
   - Re-open storage on clean datadir.
   - Write retry count = 1 to sidecar.
5. Proceed with fresh progressive boot — Phase A runs again from zero against canonical bitcoind state.
6. On eventual `commitFastSyncReady` success, the retry sidecar is cleared — future unrelated crashes get a fresh budget.

### 8.3 Sad-path exit — `abortAndExitForCrashWipe`

A class of Phase C failures indicates the Phase B `txhash2txnum` entries may include orphan-chain tx hashes from now-reorged heights. If we fall back to strict replay for these, the stale entries linger forever (strict replay starts above the Phase B checkpoint, so never overwrites them).

For this class of failures, the Controller explicitly **exits the process with code 42** rather than falling back:

1. Detection: substring match on `"reorg"` in the builder's error message — covers pre-flight detection, recovery internals, and the `applyFastSyncBlock` guard text.
2. Before exit: call `restoreNormalWriteMode()`, release `fastSyncPipelineActive`, and emit a loud operator-facing warning explaining that on next boot the crash-wipe path will auto-rebuild.
3. Leave the `FAST_SYNC_IN_PROGRESS` marker set so the next boot's startup code invokes `performFastSyncCrashWipe`.
4. `qApp->exit(42)` — Qt event loop drains, storage destructors run, process exits.

Operator experience:

- With `docker-compose restart: always` (or systemd auto-restart): auto-recovers automatically via the crash-wipe path on next boot.
- Without auto-restart: operator sees exit code 42 in logs, can manually restart.

The retry budget from §8.2 still applies — a second reorg-caused failure in the same install session triggers the "please wipe manually" message instead of looping.

### 8.4 UtxoBulkLoad internal failure routing

Failure in `runFastC2UtxoBulkLoad` (e.g., "unresolved txNum for txhash ... not present in txhash2txnum") is always symptomatic of a snapshot-vs-history-index mismatch. The Controller routes this through `abortAndExitForCrashWipe` unconditionally — even though the error message may not contain "reorg", it's always reorg-caused in practice (the snapshot references tx hashes that HistoryIndexBuild didn't write because they're on an orphaned chain).

---

## 9. Storage layer tuning

### 9.1 RocksDB v11.0.4 upgrade

Fulcrum ships with a statically-linked RocksDB. The progressive-mode branch upgraded from v9.2.1 → **v11.0.4** (released March 2026) for three classes of benefit:

- **Memory efficiency.** Ribbon filters (v1+) are ~30% smaller than Bloom filters at the same false-positive rate. `optimize_filters_for_memory` recovers an additional 15-20% by accounting for internal fragmentation.
- **Hyper-clock cache.** Replaces the legacy LRU cache with sharded clock-based eviction. Avoids LRU's mutex contention on high-read workloads (relevant for steady-state serving).
- **API improvements.** Cleaner unique_ptr handling in `DB::Open`, advanced compression options, iterator enhancements.

Full upgrade plan: see `ROCKSDB_UPGRADE_PLAN.md` at repo root.

Empirical benefit (vs. v9.2.1 baseline):

| Metric | v9.2.1 baseline | v11.0.4 + Ribbon + HyperClockCache | Δ |
|---|---:|---:|---:|
| Phase B peak RSS | *TBD* | *TBD* | *TBD* |
| Phase B wall-clock | *TBD* | *TBD* | *TBD* |
| PHASE_C_READY wall-clock | *TBD* | *TBD* | *TBD* |
| Post-boot cold-query p95 | *TBD* | *TBD* | *TBD* |

*TBD = backfilled from benchmark runs.*

### 9.2 Write-heavy mode during fast-sync

Fast-sync's write pattern — large sequential bulk inserts to 3-5 hot column families simultaneously — is pathologically mismatched with RocksDB's default tuning (optimized for steady mixed read/write). On launch of `FastHistoryIndexBuilder`, the Controller calls `Storage::enableFastSyncWriteMode` which bumps a set of options on each hot CF via `DB::SetOptions`:

- `write_buffer_size` → 256 MiB (was ~64 MiB default)
- `max_write_buffer_number` → 6 (more parallel memtable flushes)
- `level0_file_num_compaction_trigger` → 8 (was 4 default) — lets background compaction amortise across larger units while still bounding the L0 pile
- `level0_slowdown_writes_trigger` → 40 (was ~20)
- `level0_stop_writes_trigger` → 80 (was ~36)
- `disable_auto_compactions` → false — incremental background compactions run alongside writers, so disk usage stays bounded throughout fast-sync (an earlier mainnet run with fully-disabled compactions hit ENOSPC during the deferred end-of-phase sweep). The high `level0_*_writes_trigger` values keep raw write throughput effectively at the same ceiling — compaction threads run alongside writers, not in their critical path.

Hot CFs: `headers`, `txhash2txnum`, `txnum2txhash`, `blkinfo`, `shist` (for HistoryIndexBuild), plus `utxoset`, `shunspent`, `meta` (for UtxoBulkLoad).

These are all runtime-mutable via `SetOptions` — no DB reopen required.

`disableFastSyncWriteMode` is called on EVERY exit path (success and fallback) and:

1. Restores defaults on each CF.
2. Triggers `CompactRange` on each CF to compact the large accumulated L0 files.

Compaction runs asynchronously and catches up to steady state within minutes.

### 9.3 Build artifact cleanup

Progressive mode produces several GB of intermediate files that aren't needed after PHASE_C_READY. Default: **delete automatically**. Preserve via operator config.

| Path | Producer | Consumer | Cleaned at | Config to keep |
|---|---|---|---|---|
| `phase_a_segments/` | Phase A | Phase B + Phase C pre-pass | PHASE_C_READY | `keep_phase_build_artifacts = true` |
| `phase_b_runs/` | Phase B RunGen | Phase B ShardMerge | PHASE_B_READY | `keep_phase_build_artifacts = true` |
| `phase_b_merged/` | Phase B ShardMerge | Phase B BulkIngest | PHASE_B_READY | `keep_phase_build_artifacts = true` |
| `phase_b_run_manifest.json` | Phase B | Phase B | PHASE_B_READY | same |
| `phase_b_merge_manifest.json` | Phase B | Phase B | PHASE_B_READY | same |
| `{fastsync_dump_dir}/utxo.dat` | dumptxoutset | PhaseC-UtxoBulkLoad | PHASE_C_READY | `keep_fastsync_snapshot = true` |

Cleanup uses explicit `entryInfoList` + per-file `QFile::remove` + `QDir::rmdir` rather than `QDir::removeRecursively` — empirically more robust on Docker Desktop's bind-mount filesystems.

---

## 10. Configuration reference

### 10.1 The one mandatory knob

```
progressive_boot_mode = progressive | strict     # default: strict
```

Operators who want fast-sync set this to `progressive`. Everything below has sensible defaults — `progressive` is the only required opt-in.

### 10.2 Phase C fast-sync knobs

| Option | Type | Default | Range | Purpose |
|---|---|---|---|---|
| `fastsync_auto_dump` | bool | `true` | — | Fulcrum drives `dumptxoutset` itself (vs. operator pre-stages snapshot) |
| `fastsync_snapshot_path` | path | `""` | — | Override auto-dump with explicit snapshot file |
| `fastsync_dump_dir` | path | `{datadir}/fastsync/` | — | Where auto-dump writes `utxo.dat`. Must be visible to both bitcoind and Fulcrum at the SAME absolute path |
| `fastsync_dump_timeout_secs` | int | 7200 | 60..86400 | RPC timeout for `dumptxoutset` |
| `fastsync_tip_offset` | uint32 | 100 | 0..1000 | Blocks below tip to anchor snapshot. 0 = anchor at live tip |
| `fastsync_shist_workers` | uint | 8 | 0..64 | Concurrent `getblock v=3` RPC chains in HistoryIndexBuild. 0 = auto |

### 10.3 Phase A knobs (tuning rarely needed)

| Option | Type | Default | Range | Purpose |
|---|---|---|---|---|
| `phase_a_shards` | uint | 0 (auto) | 0..256 | Shard count. 0 derives from effective `worker_threads` |
| `phase_a_inflight` | uint | 256 | 1..8192 | Max concurrent in-flight append jobs |
| `phase_a_inflight_min` | uint | 0 (auto) | — | Floor for adaptive inflight reduction |
| `phase_a_queue_bytes_mib` | uint | 512 | 64..65536 | Per-shard queue byte cap |
| `phase_a_memory_hard_mib` | uint | varies | — | Global hard watermark |
| `phase_a_adaptive_enable` | bool | true | — | Disable adaptive controller (for benchmarking baselines) |
| `phase_a_flush_high_msec` | uint | — | — | High-pressure flush latency threshold |
| `phase_a_flush_low_msec` | uint | — | — | Low-pressure flush latency threshold |
| `phase_a_queued_bytes_high_mib` | uint | — | — | High-pressure queue-bytes threshold |
| `phase_a_queued_bytes_low_mib` | uint | — | — | Low-pressure queue-bytes threshold |

### 10.4 Phase B knobs

| Option | Type | Default | Range | Purpose |
|---|---|---|---|---|
| `phase_b_shards` | uint | 64 | — | Logical shard count |
| `phase_b_run_flush_records` | uint | 500000 | — | Records per in-memory buffer before spill |
| `phase_b_merge_enable` | bool | true | — | Toggle k-way merge stage (debug only) |
| `phase_b_tip_first` | bool | false | — | Prioritize newer Phase A segments first during RunGen |
| `phase_b_ingest_batch_records` | uint | — | — | Records per bulk-ingest batch |
| `phase_b_compaction_throttle` | uint | 5 | 0..7 | 7 = most aggressive throttle, 0 = disabled |

### 10.5 Phase C checkpoint + reorg knobs

| Option | Type | Default | Purpose |
|---|---|---|---|
| `phase_c_checkpoint_window_blocks` | uint | — | Blocks between Phase C checkpoint commits |
| `phase_c_reorg_delta_window_blocks` | uint | — | Max rewind depth before crossing into "too deep" territory |

### 10.6 Operator knobs

| Option | Type | Default | Purpose |
|---|---|---|---|
| `keep_phase_build_artifacts` | bool | false | Preserve `phase_a_segments/`, `phase_b_runs/`, `phase_b_merged/` past their cleanup boundaries |
| `keep_fastsync_snapshot` | bool | false | Preserve `utxo.dat` after PHASE_C_READY |
| `log_progress_interval` | uint | 1000 | Blocks between per-phase progress ping log lines. 0 = disable |

---

## 11. Observability

### 11.1 Log tag taxonomy

Every progressive-mode log line's first token after `(level) (thread)` is a bracketed phase tag. Canonical name (used in code identifiers, section headings, commit messages) is the tag contents with `Phase` prefix, e.g., `[A-BlockCapture]` ↔ `PhaseA-BlockCapture`.

**Phase A:**

| Tag | Description |
|---|---|
| `[A-BlockCapture]` | Sharded capture. Emits per-1000-block progress pings. |
| `[A-Recovery]` | Startup boot-time segment scan + checkpoint reconstruction. |
| `[A-RpaIndex]` | Reverse-prefix-address index build when `rpa=1`. Phase-A-adjacent. |

**Phase B:**

| Tag | Description |
|---|---|
| `[B-Recovery]` | Bootstrap scan of prior Phase B state. |
| `[B-RunGen]` | External-sort run-file creation from `.paseg` scans. |
| `[B-ShardMerge]` | K-way merge of sorted runs into per-shard files. |
| `[B-BulkIngest]` | Bulk-load of merged shards into RocksDB. |
| `[B-TxhashIndex]` | Umbrella tag for prep/transition/checkpoint housekeeping. |

**Phase C (strict path):**

| Tag | Description |
|---|---|
| `[C-Strict]` | Sequential `addBlock()` replay. No sub-structure. Progress pings shared with legacy strict-replay. |

**Phase C (fast-sync path):**

| Tag | Description |
|---|---|
| `[C-SnapshotAcquisition]` | `dumptxoutset` orchestration, header validation, base-height resolve, gap-fill. |
| `[C-HistoryIndexBuild]` | Parallel `getblock v=3` scan, DRA writes, per-1000-block progress. |
| `[C-UtxoBulkLoad]` | Snapshot streaming to `utxoset`/`shunspent`. UTXO-indexed progress. |
| `[C-ValidateAndCommit]` | Reorg re-check + atomic PHASE_C_READY commit. |
| `[C-TipCatchup]` | Hand-off to `addBlock()` for `(snapshot_height, current_tip]`. Shares `[C-Strict]` rendering. |

**Grep utility:**

- `grep '\[C-Strict\]' fulcrum.log` — strict replay only.
- `grep '\[C-[A-Z]' fulcrum.log` — fast-sync sub-steps only.
- `grep '\[C-' fulcrum.log` — any Phase C line.

### 11.2 Progress ping format (all block-indexed phases)

```
[TAG] height 123000, 14.0%, 1523 blocks/sec, 4821 txs/sec [Blk: 2024-11-14 09:22:41]
```

- `height` is last-processed block height.
- Percent of target range.
- Blocks/sec and txs/sec are windowed rates (not running averages) — auto-scale to per-min or per-hour on slow disks.
- Block date is pulled from the header of the block just written (not from `headerForHeight()` which may not yet see the in-flight batch).

### 11.3 Log-level discipline

Progress pings at **Info** level (default). The `(Debug)` level is reserved for sub-step diagnostics that run at sub-second cadence (adaptive controllers, per-block traces). The `(Trace)` level is for per-record diagnostics that would drown normal debug output.

`--debug` enables Debug; `--trace` enables both. The `debug=true` config flag = `--debug`.

### 11.4 Stats endpoint additions

Fulcrum's existing `/stats` HTTP endpoint on the stats interface adds a `Controller.Progressive Boot` block in progressive mode, surfacing:

- `progressive_boot_mode`
- `PHASE_A_READY`, `PHASE_B_READY`, `PHASE_C_READY`
- `phase_a_checkpoint_height`, `phase_b_checkpoint_height`, `phase_c_checkpoint_height`
- Effective worker/shard/inflight values (detected source: config vs. auto).

---

## 12. Known limitations

### 12.1 bitcoin-core v30 testnet4 — `dumptxoutset rollback` refused

Empirically, `dumptxoutset rollback <explicit-target>` returns "Could not roll back to requested height" on bitcoin-core v30 testnet4 even for a 1-block rollback on a fully-healthy chainstate. Every invocation form has been tested: positional 3-arg with options object, positional 2-arg, named arguments via `-named`, by hash vs. by height. All fail identically.

Root cause is not fully characterized but appears to be testnet4-specific (same rollback invocation succeeds on bitcoin-core v30 mainnet, verified: depth 10 at height 946393 wrote 165M UTXOs successfully in ~11 min). Most likely explanation: testnet4's built-in assumeutxo chainparams constrain block-disconnection in some way that doesn't apply to mainnet.

Fulcrum's soft-fallback handles this transparently — when `dumptxoutset rollback` is refused, the code retries with `dumptxoutset latest` and emits a prominent warning. Fast-sync proceeds with the snapshot anchored at live tip; operators on testnet4 lose the `fastsync_tip_offset` safety buffer but get a working pipeline. See the `[C-SnapshotAcquisition] `dumptxoutset rollback` failed: ... Falling back to `dumptxoutset latest`...` log banner.

### 12.2 `dumptxoutset` trust model

The UTXO set is loaded from bitcoind's own snapshot without independent validation. This is the same trust model bitcoin-core's assumeutxo uses: we trust bitcoind to produce a correct snapshot at a specific historical block, and subsequent tip catch-up runs full-validation over any blocks added after that.

If bitcoind produces a corrupt or malicious snapshot, Fulcrum has no way to detect it — the UTXO set will silently be wrong until someone queries an address whose state differs from reality.

Defense-in-depth mitigations:

- Snapshot header network-identity check (`[C-SnapshotAcquisition]`) rejects a testnet snapshot loaded against mainnet Fulcrum.
- `utxoCount` value is persisted from snapshot metadata; discrepancy would surface in operator tools like `/stats`.
- The sampled HashX invariant check before PHASE_C_READY compares bulk-load output against Phase B's reference path for randomly-selected addresses.

This is an acceptable trust boundary for the default operator setup (co-located bitcoind + Fulcrum, operator controls both). Operators with hostile-bitcoind threat models should continue to use strict mode.

### 12.3 Large snapshot file on mainnet

Mainnet's `utxo.dat` is currently ~9.4 GB and growing. Space requirements:

- `{fastsync_dump_dir}` needs ≥ 12 GB free during PhaseC-SnapshotAcquisition + UtxoBulkLoad.
- File is deleted by default at PHASE_C_READY (`keep_fastsync_snapshot = false`).

### 12.4 Phase C requires bitcoin-core ≥ v25

`dumptxoutset` with `type` argument and `getblock verbosity=3` both require bitcoin-core v25+. Older bitcoind deployments must use `progressive_boot_mode = strict`.

---

## 13. Testing

### 13.1 Unit tests

Under `src/tests/` and gated by the `ENABLE_TESTS` qmake define:

- `phase_a_segment_reader` — `.paseg` frame format, scan correctness, prefix-sum construction, per-height hash capture, duplicate-frame handling.
- `phasea_recovery_checkpoint` — Phase A startup recovery: partial-tail crash, CRC corruption boundary, multi-segment rollover, deterministic replay across shard reconfiguration, live-chaos simulation with in-flight partial tails.
- `block_scanner` — `getblock v=3` JSON parsing.
- `core_utxo_set_reader` — dumptxoutset v2 format parser.

Build and run: `qmake6 DEFINES+=ENABLE_TESTS Fulcrum.pro && make && ./Fulcrum --test <suite_name>`.

### 13.2 Fault-injection coverage

The `phasea_recovery_checkpoint` suite exercises the critical restart-safety invariants for Phase A:

- Partial-tail crash → idempotent re-recovery on second restart.
- CRC corruption at various offsets → truncation boundary correctness.
- Multi-segment rollover → checkpoint stability across segment boundaries.
- Mixed shard-generation overlap with deliberate gap → no unsafe fast-forward.
- Multi-thread shard-writer abort cycles with in-flight partial tails → per-cycle replay checkpoint parity + monotonicity.

### 13.3 Smoke test harness (external)

The companion `btc-node` repository contains end-to-end smoke test scripts that exercise the full progressive pipeline against real bitcoin-core:

- `scripts/smoke-fastc3-testnet4.sh` — clean-datadir end-to-end on testnet4.
- `scripts/smoke-fastc3-signet.sh` — clean-datadir end-to-end on signet.
- `scripts/smoke-fastc3-testnet4-reorg.sh` — stages a synthetic reorg via `invalidateblock` at Phase A tip, verifies reorg-recovery + crash-wipe + full re-pipeline.

### 13.4 Benchmark harness

`btc-node` provides `make fulcrum-bench <folder-or-path>` for timed, repeatable captures and `make fulcrum-bench-compare <baseline> <test>` for median-focused aggregation across runs.

Metrics captured per run:

- `time_to_phase_a_ready_seconds`
- `time_to_phase_b_ready_seconds`
- `time_to_full_ready_seconds`
- Window throughput (`blocks_per_sec` medians + p95)
- Compaction stall time and pending-bytes peaks
- Restart recovery time from forced mid-phase SIGKILL

### 13.5 Ship blockers (Definition-of-Done)

Must-pass conditions for upstream release:

- No Phase C correctness invariant failure (balance == fold(listunspent), reorg rewind restores exactly, etc.)
- Readiness monotonicity never regresses across restart.
- PHASE_A_READY not slower than strict-mode baseline by more than 10%.
- No restart-path emits `PeerMgr cannot be started until we have a valid genesis hash`.
- No restart-path emits `txnum2txhash ... out of range` for normal startup.
- No uncontrolled "Phase A capture already at tip ..." log spam loop.

---

## 14. Glossary

| Term | Definition |
|---|---|
| `.paseg` | Phase A segment file. Append-only capture of block metadata in the PAF1 frame format. |
| Canonical name | Formal form of a phase/sub-step identifier (e.g., `PhaseC-HistoryIndexBuild`). Used in code, commits, docs. |
| DRA | `DBRecordArray` — Fulcrum's RocksDB-backed strictly-increasing-record-number CF type. Used for `headers` and `txnum2txhash`. |
| Log tag | Bracket form of a canonical name used as the first log-line token (e.g., `[C-HistoryIndexBuild]`). |
| Main chain | Bitcoin Core's current best-known canonical chain. Not to be confused with `mainnet`. |
| PAF1 | Phase A Frame format, version 1. `.paseg` file contents. |
| Progressive mode | `progressive_boot_mode = progressive`. The phased boot path documented here. |
| `shist` | Script-hash history CF. Indexed by `hashX`, valued by sorted `vector<TxNum>`. |
| Snapshot | `utxo.dat` file produced by bitcoin-core's `dumptxoutset` RPC. Contains the UTXO set at a specific historical block. |
| Strict mode | `progressive_boot_mode = strict`. Legacy all-at-once sequential block-by-block replay from genesis. Unchanged by this branch. |
| TipCatchup | The `addBlock()` loop closing the gap from `snapshot_height` to `current_tip`. Reuses legacy strict-replay machinery. |
| TxNum | Fulcrum's 64-bit monotonic transaction number. Assigned in chain-order at insertion; used as the stable join key across CFs. |
| `txNum0` | The TxNum assigned to the first transaction of a given block. Derivable from prefix-sum of per-block `nTx`. |
| UtxoBulkLoad | `PhaseC-UtxoBulkLoad`. Streams `utxo.dat` into the utxo CFs. |
