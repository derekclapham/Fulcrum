# Snapshot Fast-Sync Spec

**Status:** foundational pivot landed. All five sub-steps implemented (`PhaseC-SnapshotAcquisition` including auto-dump + race gap-fill; `PhaseC-HistoryIndexBuild` via Option δ `getblock verbosity=3`; `PhaseC-UtxoBulkLoad`; `PhaseC-TipCatchup` via traditional `addBlock` hand-off; `PhaseC-ValidateAndCommit` via reorg recheck + atomic commit). Validated end-to-end on regtest, testnet4, and signet smoke stacks.

**Naming note:** this spec originally used non-sequential `FAST-C.1..6` tags (no `FAST-C.4`; `FAST-C.3` ran before `FAST-C.2`). Spec `03-phase-logging-and-naming.md` renames sub-steps to execution-order name-based form (`PhaseC-SnapshotAcquisition`, `PhaseC-HistoryIndexBuild`, `PhaseC-UtxoBulkLoad`, `PhaseC-TipCatchup`, `PhaseC-ValidateAndCommit`). This doc uses the new names throughout; git history retains the old names for context.

## Goal

Replace the sequential Phase C UTXO replay with a snapshot-based fast-load, reducing Phase C wall time from ~20–30 hours to single-digit hours on BTC mainnet while producing a functionally identical Electrum server database.

## Context (from existing pipeline spec)

- Phase A: captures blocks to `phase_a_segments/*.paseg` files. **Lightweight format**: only `(height, hash, header, coarse block counters, tx hash list)`. Script data NOT captured. This is the single most important constraint on what PhaseC-HistoryIndexBuild can do.
- Phase B: builds `txhash → height` index in meta CF from Phase A artifacts. Does NOT build scripthash history.
- Phase C: sequential block replay via `addBlock()`. Builds everything: utxoset, shunspent, shist, txhash2txnum, txnum2txhash, blkinfo, undo.

## Key insight

Current Phase C is O(chain_size) sequential work. Bitcoin Core already maintains the UTXO set and can export it deterministically via `dumptxoutset` (v24+). By loading that snapshot and reconstructing only the history-derived indexes, we replace the sequential bottleneck with an embarrassingly parallel one.

## Architecture

A new progressive boot mode `progressive_boot_mode=progressive-fast` enabling snapshot-based fast sync. Legacy `progressive` mode continues to work as today (traditional Phase C).

### Wire format: Bitcoin Core native `dumptxoutset` (v2)

Fulcrum consumes Bitcoin Core's own `dumptxoutset` binary format directly — there is no intermediate format and no standalone converter tool. This keeps the operator workflow to one action (point Fulcrum at a path) and eliminates a class of version-drift bugs that would come from maintaining our own file format on top.

Format authoritative source: `bitcoin/src/node/utxo_snapshot.h` (`SnapshotMetadata`) and `bitcoin/src/rpc/blockchain.cpp` (`WriteUTXOSnapshot`). Layout summary:

```
Header (51 bytes, fixed):
   5B  magic "utxo\xff"
   2B  version LE u16 (must be 2)
   4B  network magic (pchMessageStart — f9 be b4 d9 for mainnet)
  32B  base block hash (internal byte order)
   8B  coins count LE u64

Body (repeats until all coins consumed; sorted by txid ascending):
  32B  txid
  CompactSize  coins_in_group
  for each coin in group:
    CompactSize  outN
    VARINT       code = (height << 1) | coinbase_flag
    VARINT       compressed amount  (DecompressAmount)
    VARINT       nSize   (script compression discriminator)
    <variable>   script bytes:
      nSize < 6    → special script, read GetSpecialScriptSize(nSize) bytes; DecompressScript expands
      nSize >= 6   → raw script, length = (nSize - 6)
```

The format carries **no trailing integrity checksum**. Operators who want defense-in-depth against corruption should hash the source file separately. Fulcrum cross-checks `coinsCount` against entries actually read as its strongest available sanity signal.

Our reader implementation: `src/CoreUtxoSetReader.{h,cpp}`. Amount and script decompression logic is transcribed from Bitcoin Core's `src/compressor.cpp` so the Fulcrum reader does not depend on Core as a library. P2PK uncompressed-pubkey outputs (discriminator 0x04/0x05) require EC point decompression; we use Fulcrum's existing `bitcoin::CPubKey::Decompress()` which is backed by libsecp256k1.

### Source transport

Two supported paths today:

1. **Regular file.** Operator runs `bitcoin-cli dumptxoutset /path/utxo.dat latest` ahead of time, points Fulcrum at the resulting file. Straightforward but writes ~10GB to disk (mainnet).

2. **Named pipe (FIFO).** Operator creates a FIFO in a volume shared between the bitcoind and Fulcrum containers:
   ```bash
   mkfifo /shared/utxo.pipe
   bitcoin-cli dumptxoutset /shared/utxo.pipe latest &   # on bitcoind host
   # meanwhile Fulcrum opens the same path for read
   ```
   Data flows bitcoind → kernel pipe buffer → Fulcrum, never touching disk. Fulcrum's `CoreUtxoSetReader` treats this identically to a regular file.

A third path is planned (see §Open items below): Fulcrum creates the FIFO itself and drives the `dumptxoutset` RPC automatically. This removes the operator's two-terminal dance but adds orchestration complexity (RPC coordination, crash recovery around an in-flight FIFO).

### Phase C snapshot fast-sync pipeline (replaces traditional Phase C)

```
  ┌──────────────────────────┐
  │ Phase A: segments captured│
  │ Phase B: txhash→height    │
  │ PHASE_B_READY reached     │
  └──────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ PhaseC-SnapshotAcquisition      │  ← Reader implemented; auto-RPC trigger landed
  │ - Open fastsync_snapshot_path   │
  │ - Validate header (magic/ver)   │
  │ - Identify base block + network │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ PhaseC-HistoryIndexBuild        │  ← landed (Option δ: getblock verbosity=3)
  │ pre-pass: read nTx/block from   │
  │   .paseg → build (height→txNum0)│
  │ main scan (parallel workers):   │
  │ - getblock v=3 per block        │
  │ - Write headers, blkinfo,       │
  │   txhash2txnum, txnum2txhash    │
  │ - Merge-op shist[hashX] =       │
  │   serialize(txNums) directly    │
  │   (no bucket-file intermediary) │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ PhaseC-UtxoBulkLoad             │  ← bulkLoadUtxosFromSnapshot implemented;
  │ - Stream entries from reader    │    wired into Controller scaffold (no-op until
  │ - Resolve txNum via txhash2txnum│    PhaseC-HistoryIndexBuild provides the resolver).
  │ - Build TXOInfo                 │
  │ - Write utxoset + shunspent     │
  │ - Persist utxoCount             │
  └─────────────────────────────────┘
              │
              ▼
  (the originally-planned shist-drain step eliminated — shist is written directly by PhaseC-HistoryIndexBuild workers)
              │
              ▼
  ┌─────────────────────────────────┐
  │ PhaseC-TipCatchup               │  ← delegates to traditional addBlock hand-off.
  │ - Traditional addBlock() for    │
  │   blocks (H, current_tip]       │
  │ - Produces undo info for these  │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ PhaseC-ValidateAndCommit        │  ← landed (reorg recheck + atomic PHASE_C_READY).
  │ - utxoCount matches snapshot    │
  │ - Sampled hashX parity checks   │
  │ - All Phase C invariants pass   │
  │ - Set PHASE_C_READY             │
  └─────────────────────────────────┘
```

Note the pipeline order: **PhaseC-HistoryIndexBuild runs before PhaseC-UtxoBulkLoad**, because PhaseC-UtxoBulkLoad needs `txhash2txnum` populated to resolve each snapshot entry's `txNum`.

## The shist problem (design decision: Option δ)

**Core constraint:** Phase A captures only block headers + txhashes + coarse counters. It does NOT capture scripts. So at the time PhaseC-HistoryIndexBuild wants to build `shist`, it does not know which hashX each spent input belongs to — that would require knowing the prev-output's scriptPubKey.

Four candidate solutions evaluated. **Option δ chosen** — it's strictly better than α/β/γ when the operator's bitcoind is v25+ and unpruned (which is the expected deployment).

### Option α — Re-fetch full raw blocks + in-memory UTXO tracker

Walk `[0, H]` via `getblock <hash> 0` (raw hex), parse, maintain an in-memory `(txid, outN) → (hashX, txNum)` tracker, resolve each spend against the tracker.

- **Cons:** peak tracker size ≈ 2.4B entries × ~80B overhead ≈ 190GB on mainnet. Doesn't fit in memory. Disk-spilling possible but essentially reimplements traditional Phase C with worse data locality. Single-block-at-a-time, not parallelizable.

### Option β — No pre-H history

Leave `shist` empty for `[0, H]`; populate only from PhaseC-TipCatchup onward.

- **Cons:** silently **breaks** `blockchain.scripthash.get_history` for any address with pre-H activity. Wallet recovery for a formerly-active wallet would show "zero balance." Untenable for general deployment.

### Option γ — Lazy background rebuild

Server reaches `PHASE_C_READY` with pre-H shist empty; background job does α's work asynchronously.

- **Cons:** adds background worker lifecycle, reorg interaction, restart recovery, RPC contract decisions during backfill. Total work = α + scaffolding for the same end state.

### Option δ — Bitcoin Core `getblock` verbosity=3 (**chosen**)

Bitcoin Core v25+ exposes `getblock <hash> 3`, which returns each block's transactions **with the `prevout` scriptPubKey inline for every input**. Core uses its own undo data to resolve prev-outputs internally, so the caller needs no UTXO tracker at all.

**Requirements:** bitcoind v25.0+, and blocks not pruned (undo info must be present). Pruning is incompatible with Fulcrum generally — every Fulcrum deployment already meets this.

**Process:** single pre-pass builds the `(height → txNum0)` map, then parallel workers do the main scan. Every PhaseC-HistoryIndexBuild output comes from bitcoind's `getblock v=3` response — no `.paseg` txHashes list is read during the main scan, no UTXO tracker, no cross-block state.

```
Pre-pass (fast, single-threaded):
  For each .paseg file in phase_a_segments/:
    read each block frame's nTx field (u32)
  Build (height → txNum0) prefix-sum map
  // ~4 MB of file reads on mainnet; seconds of work

Main scan (N parallel workers, non-overlapping height ranges):
  For block_height in worker's range:
    b = bitcoind.getblock(hash_at(height), verbosity=3)
    WRITE headers[height]      = b.header
    WRITE blkinfo[height]      = {txNum0(height), b.nTx}

    // Per-block aggregation: hashX → sorted list of txNums touching it.
    // This mirrors addBlock()'s hashXAggregated structure.
    for (txidx, tx) in enumerate(b.tx):
      txNum = txNum0(height) + txidx
      WRITE txhash2txnum[tx.txid] = txNum
      WRITE txnum2txhash[txNum]   = tx.txid
      for vout in tx.vout:
        hashX = HashXFromByteView(vout.scriptPubKey)
        hashXAggregated[hashX].insert(txNum)
      for vin in tx.vin (non-coinbase):
        hashX = HashXFromByteView(vin.prevout.scriptPubKey)
        hashXAggregated[hashX].insert(txNum)

    // Emit shist merge ops directly — no bucket-file intermediary.
    // Merge op is commutative (ConcatOperator), so parallel workers can merge
    // into the same shist[hashX] key from different blocks without coordination.
    for (hashX, txNums) in hashXAggregated:
      batch.Merge(shist, hashX, serialize(sorted(txNums)))

    (optional) cross-check: for each tx, assert phase_b_txh[tx.txid] == height
```

Wall-time estimate (mainnet H≈900k): dominated by bitcoind's JSON serialization overhead for verbosity=3. With ~4 parallel workers, expected 45–90 min for PhaseC-HistoryIndexBuild itself; total fast-sync pipeline ~1.5–2.5 hours vs. traditional Phase C's 20–30 hours.

**Advantages over α:** zero memory tracker; embarrassingly parallel across block ranges; no cross-block state to preserve.

**Advantages over γ:** server reaches `PHASE_C_READY` only when history is actually complete — no RPC-contract complexity during any backfill window; deterministic completion.

**Fallback:** if bitcoind rejects `getblock <hash> 3` (pre-v25 or pruned), PhaseC-HistoryIndexBuild surfaces a clear error and falls back to traditional Phase C. No silent degradation to Option β.

**`phase_b_txh:*` lifecycle:** Phase B's temp txhash → height index in the `meta` CF (`src/Storage.cpp:4478`) is retained through PhaseC-HistoryIndexBuild as an optional correctness oracle. At the end of PhaseC-ValidateAndCommit, once PHASE_C_READY has been set, a single atomic `DeleteRange(phase_b_txh:)` in the same WriteBatch reclaims the ~50 GB (on mainnet) of now-redundant rows. Any crash before PHASE_C_READY leaves the oracle intact, so retry or fallback to traditional Phase C both work without Phase B needing to re-run.

**Note:** reading the nTx field from `.paseg` for the pre-pass is a workaround for a gap in what Phase B writes to RocksDB today. See `enhancements/02-phase-b-nTx-index-spec.md` for the planned follow-up that puts `(height → nTx)` directly in `meta` CF and lets PhaseC-HistoryIndexBuild drop the `.paseg` read entirely.

## Component inventory: what's built, what isn't

| Component | Status | File(s) |
|---|---|---|
| `CoreUtxoSetReader` (format parser) | ✅ implemented + tests | `src/CoreUtxoSetReader.{h,cpp}`, `src/tests/CoreUtxoSetReader_tests.cpp` |
| `Storage::bulkLoadUtxosFromSnapshot` | ✅ implemented | `src/Storage.cpp` (~180 LOC) |
| `ProgressiveFast` boot mode + config | ✅ implemented | `src/Options.{h,cpp}`, `src/App.cpp` |
| `Controller::runPhaseCFastPipeline` scaffold | ✅ implemented (returns false → traditional Phase C) | `src/Controller.{h,cpp}` |
| Automatic `dumptxoutset` RPC + FIFO creation | ❌ not implemented | — |
| PhaseC-HistoryIndexBuild (history-index builder) | ✅ landed (Option δ: getblock v=3, parallel workers, .paseg nTx pre-pass, direct shist merge, pre-pass gap-fill for Stage 2 race) | `src/FastHistoryIndexBuilder.{h,cpp}`, `src/PhaseASegmentReader.{h,cpp}` |
| ~~shist-drain intermediary~~ | ❌ **cut** — shist is written directly by PhaseC-HistoryIndexBuild's workers via `batch.Merge`, matching how traditional `addBlock()` already writes shist at `Storage.cpp:3973`. The bucket-file intermediary would have cost ~540 GB of transient disk on mainnet (13.5B tuples × 40 B each) without buying any correctness or parallelism we don't already get at the block-range level. | — |
| PhaseC-TipCatchup (tip catch-up) | ✅ via traditional `addBlock()` hand-off once PHASE_C_READY fires | existing state-machine path |
| PhaseC-ValidateAndCommit (validate + commit) | ✅ landed (reorg recheck on snapshot base hash; atomic commit) | `Controller::onFastC3Finished` + `Storage::commitFastSyncReady` |
| End-to-end integration test | ❌ not run | — |

## Configuration surface

- `progressive_boot_mode=progressive-fast` — activates the fast-sync pipeline. If the pipeline returns false (because snapshot is missing, invalid, or not-yet-implemented stages fall back), traditional Phase C runs transparently.
- `fastsync_snapshot_path` — absolute path to read from. May be a regular file or a named pipe. Empty = no fast-sync attempted.
- `fastsync_shist_workers` — **repurposed** as parallelism for PhaseC-HistoryIndexBuild's main scan (was the originally-planned shist-drain step before the bucket-file cut). Default 4, range [0, 64]; 0 = auto.

## Correctness validation (PhaseC-ValidateAndCommit, when implemented)

Must pass before flipping `PHASE_C_READY`:
- `storage->utxoSetSize() == snapshot.coinsCount`
- `storage->latestTip()` corresponds to snapshot base block + tip catch-up delta
- Sampled parity: N random scripthashes' `listunspent` totals match sum of `amount` from utxoset rows with matching hashX
- Existing `validatePhaseCReadiness()` invariants

## Open items (beyond shist decision)

- **Auto RPC trigger.** Fulcrum drives the `dumptxoutset` RPC itself (worker thread, blocking FIFO read, event-loop-pumped callback correlation). Eliminates the operator's two-terminal workflow. Non-trivial because submitRequest is async + FIFO reads block cooperatively.
- **Snapshot-height validation against bitcoind.** Cross-check that the block at `header.baseBlockHash` hasn't been reorged between snapshot capture and Fulcrum ingestion.
- **Resumable fast-sync.** If PhaseC-UtxoBulkLoad or PhaseC-HistoryIndexBuild is interrupted, the partial writes leave the DB in an inconsistent state. Today the caller must drop the DB and restart. A manifest-driven checkpoint system (as sketched in spec 00) should cover this.
- **Network magic enforcement.** Reader parses network magic but doesn't enforce a match against Fulcrum's configured network. Trivial to add once we know where the network name lives in options.
- **Memory pressure during PhaseC-HistoryIndexBuild (Option α or γ).** Not applicable under the chosen Option δ — bitcoind does prevout resolution, no tracker required.

## Relationship to existing spec `00-progressive-pipeline-spec.md`

- Phase A and Phase B: unchanged, preserved
- Phase C: a new mode (`progressive-fast`) adds PhaseC-SnapshotAcquisition through PhaseC-ValidateAndCommit as alternative to existing sequential replay
- Phase D: unchanged (pending work in original spec)
- No removals from existing spec; this is purely additive
