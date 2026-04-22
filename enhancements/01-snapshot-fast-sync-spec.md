# Snapshot Fast-Sync Spec

## Goal

Replace the sequential Phase C UTXO replay with a snapshot-based fast-load using Bitcoin Core's `dumptxoutset`, reducing Phase C wall time from ~20-30 hours to 1-3 hours on BTC mainnet while producing a functionally identical Electrum server database.

## Context (from existing pipeline spec)

- Phase A: captures blocks to `phase_a_segments/*.paseg` files. **Lightweight format**: only `(height, hash, header, coarse block counters, tx hash list)`. Script data NOT captured.
- Phase B: builds `txhash → height` index in meta CF from Phase A artifacts. Does NOT build scripthash history despite spec claims.
- Phase C: sequential block replay via `addBlock()`. Builds everything: utxoset, shunspent, shist, txhash2txnum, txnum2txhash, blkinfo, undo.

## Key insight

Current Phase C is O(chain_size) sequential work. Bitcoin Core already maintains the UTXO set and can export it deterministically via `dumptxoutset` (v24+). By loading that snapshot and reconstructing only the history-derived indexes, we replace the sequential bottleneck with an embarrassingly parallel one.

## Non-goals

- Not replacing Phase A or Phase B. Both remain required.
- Not changing correctness invariants. All four Phase C invariants (no simultaneous unspent+spent, reorg rollback exactness, balance=fold(listunspent), utxo.get_info unambiguous) must hold.
- Not changing the Electrum protocol surface. Wallet queries return identical responses.
- Not supporting bitcoind < v24. `dumptxoutset` is v24+ only. Fallback to traditional Phase C when unsupported.
- Not optimizing Phase A or Phase B capture time.

## Architecture

A new progressive boot mode `progressive_boot_mode=progressive-fast` enabling snapshot-based fast sync. Legacy `progressive` mode continues to work as today (traditional Phase C).

### Phase C-Fast (replaces traditional Phase C)

```
  ┌──────────────────────────┐
  │ Phase A: segments captured│
  │ Phase B: txhash→height    │
  │ PHASE_B_READY reached     │
  └──────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.1: Snapshot acquisition  │
  │ - bitcoind.dumptxoutset@H       │
  │ - Download snapshot stream      │
  │ - Validate header/CRC/height    │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.2: UTXO bulk load        │
  │ - Parse entries                 │
  │ - Resolve txNum via Phase B idx │
  │ - Build TXOInfo                 │
  │ - Write utxoset + shunspent     │
  │ - Persist utxoCount             │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.3: History index build   │
  │ - Single-threaded scan:         │
  │   segments → (hashX, txnum) tuples│
  │ - In-memory UTXO tracker        │
  │   for input scripthash resolve  │
  │ - Partition by hashX prefix     │
  │ - Emit bucket files             │
  │ - Write txhash2txnum,           │
  │   txnum2txhash, blkinfo, headers│
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.4: Parallel shist build  │
  │ - N workers, each consumes 1    │
  │   bucket file                   │
  │ - Sort within bucket by txnum   │
  │ - Write shist via Merge op      │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.5: Thin tip catch-up     │
  │ - Traditional addBlock() for    │
  │   blocks [H, current_tip]       │
  │ - Produces undo info for these  │
  └─────────────────────────────────┘
              │
              ▼
  ┌─────────────────────────────────┐
  │ FAST-C.6: Validation            │
  │ - utxoCount matches snapshot    │
  │ - Sampled hashX parity checks   │
  │ - All Phase C invariants pass   │
  │ - Set PHASE_C_READY             │
  └─────────────────────────────────┘
```

## Component design

### 1. Snapshot acquisition (`BitcoinD_SnapshotClient`)

New class in `src/BitcoinD_SnapshotClient.{h,cpp}`. Extends existing `BitcoinDMgr` usage.

**API:**
```cpp
class BitcoinD_SnapshotClient : public QObject {
public:
    struct SnapshotMetadata {
        QByteArray blockHash;       // 32 bytes
        quint32 blockHeight;
        quint64 utxoCount;
        quint64 fileSizeBytes;
    };

    /// Call `dumptxoutset` on bitcoind, streaming the result to a temp file.
    /// Returns a future that resolves when the snapshot is fully downloaded.
    /// Progress reported via signal.
    QFuture<SnapshotResult> requestSnapshot(const QString & outputPath);

signals:
    void progress(quint64 bytesReceived, quint64 totalBytes);
};
```

**Implementation notes:**
- `dumptxoutset` writes a local file on bitcoind's side. We either mount the volume for direct read OR stream via RPC `getblockchaininfo`+`scantxoutset` (slower but universal).
- MVP: ask user to provide path to locally-produced dumptxoutset file. Later, automate via RPC.

### 2. Snapshot file parser (`TxOutSetParser`)

New class in `src/TxOutSetParser.{h,cpp}`.

**Bitcoin Core `dumptxoutset` format (v24+):**
- Header: 8-byte magic `"utxo...\0"` + 4-byte version + 32-byte block hash + 4-byte block height + 8-byte UTXO count
- Repeated entries, each: txid(32) + compact-encoded outN + scriptPubKey(compact-size prefix + bytes) + amount(varint) + height+coinbase_flag(varint)
- Trailing CRC32

**API:**
```cpp
class TxOutSetParser {
public:
    explicit TxOutSetParser(QIODevice * input);

    bool readHeader(SnapshotMetadata * out, QString * err);

    struct Entry {
        QByteArray txHash;       // 32 bytes
        quint32 outN;
        qint64 amount;           // satoshis
        QByteArray scriptPubKey;
        quint32 height;
        bool isCoinbase;
    };

    /// Returns false at EOF or on error.
    bool nextEntry(Entry * out, QString * err);

    bool verifyChecksum(QString * err);

    quint64 entriesRead() const;
};
```

### 3. Snapshot bulk loader (`SnapshotUtxoLoader`)

New class in `src/SnapshotUtxoLoader.{h,cpp}`.

**Inputs:**
- `TxOutSetParser` providing entries
- Reference to `Storage` (access to column families and write batch helpers)
- Access to Phase B's `txhash → height` index for **optional** height cross-check, and to txhash2txnum builder

**Process:**
1. For each snapshot entry:
   - Compute `hashX = SHA256(scriptPubKey)` (Fulcrum's existing helper)
   - Compute `txNum` — **this requires txhash2txnum to already exist**, which it does not before Phase C runs. Solution: the txhash2txnum is built in FAST-C.3, so the bulk load must be interleaved: accumulate snapshot entries in memory (or spill to disk), then after FAST-C.3, write utxoset entries with the now-known txNums. Alternative: snapshot entries provide (txhash, height), we can compute txnum if we have a (block_height → first_txnum) map which is cheap to compute from Phase A's tx-count metadata.
   - **Chosen approach**: compute `(height → first_txnum)` bookkeeping map from Phase A metadata (tx counts per block). Then for each snapshot entry, look up `txNum = firstTxnumAt(height) + tx_index_in_block`. **Problem**: snapshot entries don't include the tx index within block. They include only (txhash, outN, scriptPubKey, amount, height, coinbase_flag).
   - **Revised approach**: the txNum lookup needs a full `txhash → txNum` index. FAST-C.3 (which scans all blocks and assigns txNums in order) must run **before** the snapshot bulk-load can complete utxoset writes. OR we accept that utxoset entries are written with a placeholder txNum and patched after FAST-C.3. Placeholder approach is hacky; better to reorder: run FAST-C.3 first (without utxoset writes, just txhash2txnum and other indexes), then FAST-C.2 can do utxoset with lookups against the newly-built txhash2txnum.

**FINAL pipeline order:**
```
FAST-C.1: Snapshot acquisition (download to local file)
FAST-C.3: History index build (builds txhash2txnum, txnum2txhash, blkinfo, headers, emits shist buckets)
FAST-C.2: UTXO bulk load (uses txhash2txnum to resolve txnums for snapshot entries)
FAST-C.4: Parallel shist build (consumes bucket files from FAST-C.3)
FAST-C.5: Thin tip catch-up (traditional addBlock for [snapshotHeight..tip])
FAST-C.6: Validation
```

### 4. History index builder (`FastHistoryScanner`)

New class in `src/FastHistoryScanner.{h,cpp}`.

**Inputs:**
- `phase_a_segments/` directory of segment files
- Target height range `[0, snapshotHeight]`
- Output directory for shist bucket files

**Problem:** Phase A segments don't contain enough data. We need the full block payloads, which must come from somewhere.

**Solution options (evaluated):**
- **A. Re-download blocks from bitcoind.** Works but slow; defeats the purpose.
- **B. Stream blocks from bitcoind once, during this phase, and process them.** Acceptable: single linear pass, can be parallel within block.
- **C. Extend Phase A to capture more data per block.** Clean but requires changes to Phase A and re-capture.
- **D. Read raw block files from bitcoind's `blocks/` directory.** Fast (direct disk reads) but requires deployment assumption (co-located bitcoind + Fulcrum with readable path).

**Chosen: Option B.** Download blocks on-demand from bitcoind during this phase, process them in order. Reuses existing `BitcoinDMgr` infrastructure. Parallelism comes from prefetching upcoming blocks while processing the current one.

**Memory requirement:** in-memory UTXO tracker `std::unordered_map<TXO, hashX>` sized up to peak UTXO count (~50M entries for BTC). At ~70 bytes per entry including map overhead: ~3.5GB peak. Release entries as UTXOs get spent.

**Output:**
- Writes `txhash2txnum` and `txnum2txhash` entries (via merge ops) as it goes
- Writes `blkinfo` and `headers`
- Emits to bucket files: `phase_c_fast/shist_buckets/bucket-NN.sbb` where NN is scripthash first-byte prefix
- Each bucket file contains: `(hashX, height, txnum)` tuples, sorted by appending order

### 5. Parallel shist builder (`FastShistBuilder`)

New class in `src/FastShistBuilder.{h,cpp}`.

Takes the 256 bucket files from FAST-C.3 and processes them with N workers.

For each bucket:
1. Read all tuples
2. Group by hashX, sort within hashX by txnum
3. For each hashX, call `batch.Merge(shist_cf, hashX, serialize(txnums))` via the existing ConcatOperator
4. Commit batches of reasonable size

### 6. Tip catch-up

Existing `addBlock` path, with `inPhaseCReplay = true` for WAL-disabled writes. Processes blocks `[snapshotHeight+1, currentTip]`. Usually ≤100 blocks, seconds of work.

### 7. Validation

- Compare `utxoCount` metric against snapshot header's claimed UTXO count
- Sampled scripthash history parity: pick N random scripthashes, compute via alternative path (scan), compare
- Invariant checks that already exist in `validatePhaseCReadiness`

## Storage additions

No new column families. All data goes into existing CFs with existing formats.

New directory: `datadir/phase_c_fast/` containing:
- `snapshot.utxo.dat` — downloaded snapshot file (cleaned up after successful load)
- `shist_buckets/bucket-NN.sbb` — intermediate tuple buckets (cleaned up after successful build)
- `phase_c_fast_manifest.json` — progress tracking across restart

## Controller integration

Add `ProgressiveBootMode::ProgressiveFast` enum value. When active:
- Progressive Phase A and Phase B run as today
- On `PHASE_B_READY`, trigger `runPhaseCFastPipeline()` instead of `runPhaseCProgressivePipeline()`
- `runPhaseCFastPipeline()` orchestrates FAST-C.1 through FAST-C.6
- On any failure: fall back to traditional Phase C

## Fallback behavior

If snapshot acquisition fails, snapshot validation fails, or bitcoind version check fails:
- Log clear reason
- Automatically fall back to traditional `runPhaseCProgressivePipeline`
- User sees "falling back to full Phase C replay" message

## Configuration

New Options:
- `fastsync_enabled` (bool, default `false` initially) — master switch
- `fastsync_snapshot_path` (string, default empty) — optional pre-downloaded snapshot file path; if provided, skips FAST-C.1 acquisition
- `fastsync_shist_workers` (int, default 4) — parallelism for FAST-C.4
- `fastsync_tracker_memory_cap_mib` (int, default 4096) — memory budget for in-memory UTXO tracker during FAST-C.3

## Correctness validation

Must pass before flipping `PHASE_C_READY`:
- `storage->utxoSetSize() == snapshot.utxoCount`
- `storage->latestTip()` corresponds to `snapshotHeight` + tip catch-up delta
- Sampled parity: 100 random scripthashes' history matches what traditional replay would produce (requires auxiliary reference; MVP uses Phase B's txhash→height cross-check)
- Existing `validatePhaseCReadiness()` invariants

## Testing strategy

### Unit tests
- `TxOutSetParser` with known-good fixture files (small synthetic snapshots)
- `SnapshotUtxoLoader` with synthetic entries, verify DB state
- `FastHistoryScanner` with synthetic blocks, verify bucket output
- `FastShistBuilder` with synthetic buckets, verify shist output

### Integration tests
- Full fast-sync against a testnet dataset (smaller)
- Diff against traditional Phase C output for same dataset

### Smoke test
- Build image, start against real bitcoind, observe:
  - Fast-sync phases log progress
  - Validation passes
  - Basic RPCs return expected results

## Implementation scope (this session)

Phased delivery:

**Milestone 1 (must-have):**
- Full spec ✓
- Branch ✓
- `TxOutSetParser` + unit tests
- `SnapshotUtxoLoader` scaffolding
- Documentation updates

**Milestone 2 (should-have):**
- `FastHistoryScanner` sketch
- Controller integration scaffolding with fallback
- Build cleanly

**Milestone 3 (stretch):**
- `FastShistBuilder`
- End-to-end wiring
- Smoke test against actual bitcoind

**Milestone 4 (post-session):**
- Full integration test harness
- Automated snapshot download (not manual file path)
- Review agent pass
- Diff validation harness

## Risks

- **Bitcoin Core `dumptxoutset` file format may drift between versions.** Mitigation: version check + unit tests with multi-version fixtures.
- **In-memory UTXO tracker memory pressure.** Mitigation: configurable cap; graceful failure with clear message if exceeded.
- **Concurrent bitcoind reorg during snapshot acquisition.** Mitigation: snapshot is taken at a specific height; validate after fact that block at that height hasn't been reorged.
- **Scripthash derivation differences between Fulcrum's internal format and snapshot-provided scriptPubKey.** Mitigation: reuse Fulcrum's existing scripthash helper; test against fixtures.
- **Checkpoint monotonicity across restart during fast-sync.** Mitigation: per-phase manifest persistence; each phase is idempotent.

## Relationship to existing spec `00-progressive-pipeline-spec.md`

- Phase A and Phase B: unchanged, preserved
- Phase C: a new mode (`progressive-fast`) adds FAST-C.1 through FAST-C.6 as alternative to existing sequential replay
- Phase D: unchanged (pending work in original spec)
- No removals from existing spec; this is additive

## Open questions for implementation

- Does the existing `BitcoinDMgr` expose a streaming RPC interface for large responses, or do we need to add one? (`dumptxoutset` can produce multi-GB responses.)
- Does Fulcrum's TXOInfo serialization expose a constructor from `(amount, hashX, height, txNum, tokenDataPtr=null)` suitable for bulk construction?
- What's the cheapest path to get Phase A metadata (tx count per block) for the `(height → first_txnum)` bookkeeping needed during FAST-C.2?
- Should the new pipeline write through `WriteBatch` with disabled WAL (like existing Phase C replay)? Yes, reuse `p->db.replayWriteOpts`.
