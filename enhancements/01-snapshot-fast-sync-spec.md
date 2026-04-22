# Snapshot Fast-Sync Spec

**Status:** foundational pivot landed; FAST-C.3 (history index) unblocked pending a design decision on pre-snapshot history coverage.

## Goal

Replace the sequential Phase C UTXO replay with a snapshot-based fast-load, reducing Phase C wall time from ~20–30 hours to single-digit hours on BTC mainnet while producing a functionally identical Electrum server database.

## Context (from existing pipeline spec)

- Phase A: captures blocks to `phase_a_segments/*.paseg` files. **Lightweight format**: only `(height, hash, header, coarse block counters, tx hash list)`. Script data NOT captured. This is the single most important constraint on what FAST-C.3 can do.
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

### Phase C-Fast pipeline (replaces traditional Phase C)

```
  ┌──────────────────────────┐
  │ Phase A: segments captured│
  │ Phase B: txhash→height    │
  │ PHASE_B_READY reached     │
  └──────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.1: Snapshot acquisition  │  ← Reader implemented; auto-RPC trigger pending
  │ - Open fastsync_snapshot_path   │
  │ - Validate header (magic/ver)   │
  │ - Identify base block + network │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.3: History index build   │  ← NOT implemented. Requires design decision
  │ - Scan blocks [0, H]            │    (see §The shist problem below).
  │ - Build txhash2txnum / txnum2txhash│
  │ - Build headers, blkinfo        │
  │ - Emit (hashX, txnum) tuples    │
  │   to shist bucket files         │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.2: UTXO bulk load        │  ← bulkLoadUtxosFromSnapshot implemented;
  │ - Stream entries from reader    │    wired into Controller scaffold (no-op until
  │ - Resolve txNum via txhash2txnum│    FAST-C.3 provides the resolver).
  │ - Build TXOInfo                 │
  │ - Write utxoset + shunspent     │
  │ - Persist utxoCount             │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.4: Parallel shist build  │  ← NOT implemented.
  │ - N workers, each 1 bucket file │
  │ - Sort within bucket by txnum   │
  │ - Write shist via Merge op      │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.5: Thin tip catch-up     │  ← NOT implemented.
  │ - Traditional addBlock() for    │
  │   blocks (H, current_tip]       │
  │ - Produces undo info for these  │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.6: Validation            │  ← NOT implemented.
  │ - utxoCount matches snapshot    │
  │ - Sampled hashX parity checks   │
  │ - All Phase C invariants pass   │
  │ - Set PHASE_C_READY             │
  └─────────────────────────────────┘
```

Note the pipeline order: **FAST-C.3 runs before FAST-C.2**, because FAST-C.2 needs `txhash2txnum` populated to resolve each snapshot entry's `txNum`.

## The shist problem (open design decision)

**Core constraint:** Phase A captures only block headers + txhashes + coarse counters. It does NOT capture scripts. So at the time FAST-C.3 wants to build `shist`, it does not know which hashX each spent input belongs to — that would require knowing the prev-output's scriptPubKey.

Three candidate solutions, each with significant tradeoffs:

### Option α — Re-fetch full blocks from bitcoind during FAST-C.3

Walk `[0, H]` asking bitcoind for each block via `getblock <hash> 0` (raw), parse, and maintain an in-memory UTXO tracker so that each spend can be resolved to its hashX.

- **Pros:** gives us full pre-snapshot history. Matches current electrum-server semantics exactly.
- **Cons:**
  - ~600GB of block data (mainnet) transferred from bitcoind, even over loopback.
  - In-memory UTXO tracker at ~140M entries × (hashX=20B + txnum=8B + outN=4B + map overhead) ≈ 6–10GB peak. Needs disk-backed spilling or aggressive pruning.
  - Wall-clock: likely dominated by bitcoind serving blocks. Single-threaded bitcoind block RPC might cap this at a few hundred MB/s → several hours.
  - This is ~50–70% of the wall-time improvement we're chasing. Questionable ROI.

### Option β — Accept empty pre-H history; build shist only from H onward

FAST-C.3 builds `txhash2txnum`, `txnum2txhash`, `headers`, `blkinfo` from Phase A data alone (which already has enough). `shist` is only populated by FAST-C.5 (tip catch-up) and traditional `addBlock` going forward.

- **Pros:** dramatically simpler; fastest possible Phase C. No re-fetch, no in-memory tracker.
- **Cons:**
  - **Breaks wallet recovery for any address with pre-H activity.** Electrum clients call `blockchain.scripthash.get_history` and expect ALL history since genesis. An empty pre-H result silently produces an "empty wallet" view of formerly-active addresses.
  - This is a **correctness regression** from an Electrum protocol standpoint, not just a performance/feature compromise. It makes Fulcrum unsuitable for wallet-recovery use cases, which are one of the primary reasons people run an Electrum server.

### Option γ — Lazy shist build: server-up with empty pre-H, rebuild in background

Server reaches `PHASE_C_READY` with pre-H shist empty (per Option β). A background job begins Option α (re-fetch + tracker) and populates shist asynchronously. A marker in meta CF records how far the background build has progressed; `get_history` RPCs can either block, serve partial, or return a diagnostic error for unfinished scripthashes.

- **Pros:** user-visible fast-sync completion (server reaches tip-in-sync quickly); history backfills over the following hours without blocking tip processing.
- **Cons:**
  - RPC semantics become nondeterministic during the backfill window. We have to choose an operator-visible contract (wait? error? partial?) and document it.
  - More moving parts: background worker lifecycle, interaction with reorg handling, re-entrancy if server restarts mid-backfill.
  - Still pays Option α's full cost, just asynchronously.

### Recommendation (pending user decision)

Option γ gives the best user experience — fast apparent sync, eventual correctness, explicit operator contract for the in-between state. Option α is the honest path for a "production-ready on day one" goal. Option β is untenable for general-purpose deployment.

**The user decision needed:** α or γ, and (if γ) what the `get_history` contract should be during backfill.

## Component inventory: what's built, what isn't

| Component | Status | File(s) |
|---|---|---|
| `CoreUtxoSetReader` (format parser) | ✅ implemented + tests | `src/CoreUtxoSetReader.{h,cpp}`, `src/tests/CoreUtxoSetReader_tests.cpp` |
| `Storage::bulkLoadUtxosFromSnapshot` | ✅ implemented | `src/Storage.cpp` (~180 LOC) |
| `ProgressiveFast` boot mode + config | ✅ implemented | `src/Options.{h,cpp}`, `src/App.cpp` |
| `Controller::runPhaseCFastPipeline` scaffold | ✅ implemented (returns false → traditional Phase C) | `src/Controller.{h,cpp}` |
| Automatic `dumptxoutset` RPC + FIFO creation | ❌ not implemented | — |
| FAST-C.3 history-index builder | ❌ not implemented (blocked on shist decision) | — |
| FAST-C.4 parallel shist drain | ❌ not implemented | — |
| FAST-C.5 thin tip catch-up | ❌ not implemented (but mostly reuses existing `addBlock`) | — |
| FAST-C.6 validation | ❌ not implemented | — |
| End-to-end integration test | ❌ not run | — |

## Configuration surface

- `progressive_boot_mode=progressive-fast` — activates the fast-sync pipeline. If the pipeline returns false (because snapshot is missing, invalid, or not-yet-implemented stages fall back), traditional Phase C runs transparently.
- `fastsync_snapshot_path` — absolute path to read from. May be a regular file or a named pipe. Empty = no fast-sync attempted.
- `fastsync_shist_workers` — parallelism for FAST-C.4 (once implemented). Default 4, range [0, 64]; 0 = auto.

## Correctness validation (FAST-C.6, when implemented)

Must pass before flipping `PHASE_C_READY`:
- `storage->utxoSetSize() == snapshot.coinsCount`
- `storage->latestTip()` corresponds to snapshot base block + tip catch-up delta
- Sampled parity: N random scripthashes' `listunspent` totals match sum of `amount` from utxoset rows with matching hashX
- Existing `validatePhaseCReadiness()` invariants

## Open items (beyond shist decision)

- **Auto RPC trigger.** Fulcrum drives the `dumptxoutset` RPC itself (worker thread, blocking FIFO read, event-loop-pumped callback correlation). Eliminates the operator's two-terminal workflow. Non-trivial because submitRequest is async + FIFO reads block cooperatively.
- **Snapshot-height validation against bitcoind.** Cross-check that the block at `header.baseBlockHash` hasn't been reorged between snapshot capture and Fulcrum ingestion.
- **Resumable fast-sync.** If FAST-C.2 or FAST-C.3 is interrupted, the partial writes leave the DB in an inconsistent state. Today the caller must drop the DB and restart. A manifest-driven checkpoint system (as sketched in spec 00) should cover this.
- **Network magic enforcement.** Reader parses network magic but doesn't enforce a match against Fulcrum's configured network. Trivial to add once we know where the network name lives in options.
- **Memory pressure during FAST-C.3 (Option α or γ).** Configurable cap; graceful degradation via disk-backed tracker.

## Relationship to existing spec `00-progressive-pipeline-spec.md`

- Phase A and Phase B: unchanged, preserved
- Phase C: a new mode (`progressive-fast`) adds FAST-C.1 through FAST-C.6 as alternative to existing sequential replay
- Phase D: unchanged (pending work in original spec)
- No removals from existing spec; this is purely additive
