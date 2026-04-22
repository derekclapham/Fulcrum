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

## The shist problem (design decision: Option δ)

**Core constraint:** Phase A captures only block headers + txhashes + coarse counters. It does NOT capture scripts. So at the time FAST-C.3 wants to build `shist`, it does not know which hashX each spent input belongs to — that would require knowing the prev-output's scriptPubKey.

Four candidate solutions evaluated. **Option δ chosen** — it's strictly better than α/β/γ when the operator's bitcoind is v25+ and unpruned (which is the expected deployment).

### Option α — Re-fetch full raw blocks + in-memory UTXO tracker

Walk `[0, H]` via `getblock <hash> 0` (raw hex), parse, maintain an in-memory `(txid, outN) → (hashX, txNum)` tracker, resolve each spend against the tracker.

- **Cons:** peak tracker size ≈ 2.4B entries × ~80B overhead ≈ 190GB on mainnet. Doesn't fit in memory. Disk-spilling possible but essentially reimplements traditional Phase C with worse data locality. Single-block-at-a-time, not parallelizable.

### Option β — No pre-H history

Leave `shist` empty for `[0, H]`; populate only from FAST-C.5 onward.

- **Cons:** silently **breaks** `blockchain.scripthash.get_history` for any address with pre-H activity. Wallet recovery for a formerly-active wallet would show "zero balance." Untenable for general deployment.

### Option γ — Lazy background rebuild

Server reaches `PHASE_C_READY` with pre-H shist empty; background job does α's work asynchronously.

- **Cons:** adds background worker lifecycle, reorg interaction, restart recovery, RPC contract decisions during backfill. Total work = α + scaffolding for the same end state.

### Option δ — Bitcoin Core `getblock` verbosity=3 (**chosen**)

Bitcoin Core v25+ exposes `getblock <hash> 3`, which returns each block's transactions **with the `prevout` scriptPubKey inline for every input**. Core uses its own undo data to resolve prev-outputs internally, so the caller needs no UTXO tracker at all.

**Requirements:** bitcoind v25.0+, and blocks not pruned (undo info must be present). Pruning is incompatible with Fulcrum generally — every Fulcrum deployment already meets this.

**Process (parallel across non-overlapping height ranges):**
```
For block_height in [0, H]:
  b = getblock(hash_at(block_height), verbosity=3)
  For tx in b.tx (in block order):
    assign txNum = next monotonic
    write txhash2txnum, txnum2txhash
    For vout in tx.vout:
      hashX = hashFromScriptPubKey(vout.scriptPubKey)
      emit (hashX, txNum) CREATE to bucket file
    For vin in tx.vin (non-coinbase):
      hashX = hashFromScriptPubKey(vin.prevout.scriptPubKey)  // from bitcoind, no tracker
      emit (hashX, txNum) SPEND to bucket file
  write headers[block_height] = b.header
  write blkinfo[block_height] = {txNum0, nTx}
```

Wall-time estimate (mainnet H≈900k): dominated by bitcoind's JSON serialization overhead for verbosity=3. With ~4 parallel workers, expected 1–2 hours vs. α's 3–5 hours vs. traditional Phase C's 20–30 hours.

**Advantages over α:** zero memory tracker; embarrassingly parallel across block ranges; no cross-block state to preserve.

**Advantages over γ:** server reaches `PHASE_C_READY` only when history is actually complete — no RPC-contract complexity during any backfill window; deterministic completion.

**Fallback:** if bitcoind rejects `getblock <hash> 3` (pre-v25 or pruned), FAST-C.3 surfaces a clear error and falls back to traditional Phase C. No silent degradation to Option β.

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
