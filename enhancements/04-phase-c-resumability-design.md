# Phase C Resumability — Design (proposal)

**Status:** design-only; implementation lands in a follow-up branch.
**Branch:** `feature/progressive-resilience`
**Scope:** add mid-run resumability to `[C-HistoryIndexBuild]` so a crash, kill, or fatal RPC error doesn't throw away the hours of Phase C work already landed in the DB.

---

## 1. Problem

Phase C today is an "all or nothing" span. `PHASE_C_READY` is the first durable checkpoint after `PHASE_B_READY`. Anything between those markers — a 6-to-12-hour window on mainnet — is durable state *in the DB* but not durable in the protocol sense: on any non-success exit, the `FAST_SYNC_IN_PROGRESS` marker triggers `performFastSyncCrashWipe` (§8.2 of `doc/progressive-mode-architecture.md`), which deletes **everything** and re-runs Phase A from height zero.

Observed failure modes that trip this:

| Failure                            | Cause                                                                                    | Today's outcome           |
|------------------------------------|------------------------------------------------------------------------------------------|---------------------------|
| Transient `getblock` timeout       | bitcoind load spike, peer reshuffle                                                      | crash-wipe (pre-`1e97f0f`; now retried at the RPC layer) |
| Transient `getblockhash` timeout   | same                                                                                     | crash-wipe (pre-`1e97f0f`) |
| Operator `docker stop` during run  | intentional — disk, upgrade, reboot                                                      | crash-wipe                 |
| OOM killer                         | memory pressure on other workloads                                                       | crash-wipe                 |
| Power loss / kernel panic          | hardware                                                                                 | crash-wipe                 |
| Fulcrum bug in write path          | e.g. parse error, assertion                                                              | crash-wipe                 |

The retry helper landed in `1e97f0f` covers the first two — the single highest-frequency class. But "operator needs to stop" and "machine dies" are structural concerns with no retry remedy. For those we need the run to be restartable, not just retryable.

---

## 2. Goals and non-goals

### Goals

1. On restart after a mid-`[C-HistoryIndexBuild]` exit, resume from the last durable checkpoint instead of wiping.
2. Preserve **all** existing safety guarantees: no way for a resumed run to commit an index that strict-replay would compute differently from genesis.
3. Keep the changes to the write path minimal — checkpointing is a side-band concern, not a restructuring of the main scan.
4. Keep the checkpoint overhead under ~1% of per-block throughput. Approximation: if `[C-HistoryIndexBuild]` at peak does ~12 blk/s × ~20k tx/blk ≈ 240k tx/s, a checkpoint every 1000 blocks / every 5 minutes (whichever first) costs at most ~6 ms of flush amortised.

### Non-goals

- Checkpointing `[C-UtxoBulkLoad]`. It's a single streaming pass that takes 15–30 min on mainnet; restarting it from scratch is acceptable and the internals of `loadtxoutset`-style streaming don't cleanly checkpoint.
- Checkpointing `[C-SnapshotAcquisition]`. Already durable as a filesystem artefact (`utxo.dat`) — survives restart by default; no new machinery needed.
- Checkpointing Phase A or Phase B. Already resumable via `phase_manifest.json` and `phase_b_manifest.json` (covered in §6 of the architecture doc).

---

## 3. Current state model

What's durable in the DB as Phase C runs (per `doc/progressive-mode-architecture.md` §5):

| CF / path                       | Written by                     | When                                    | Resumable safely? |
|---------------------------------|--------------------------------|-----------------------------------------|-------------------|
| `headers` (DRA)                 | `[C-HistoryIndexBuild]`        | per-block during main scan              | yes, if canonical |
| `txnum2txhash` (DRA)            | `[C-HistoryIndexBuild]`        | per-block during main scan              | yes, if canonical |
| `blkinfo`                       | `[C-HistoryIndexBuild]`        | per-block during main scan              | yes, if canonical |
| `scripthash_history` (shist)    | `[C-HistoryIndexBuild]`        | per-block during main scan              | yes, if canonical |
| `txhash2txnum` additions        | `[C-HistoryIndexBuild]`        | per-block during main scan              | yes, if canonical |
| `utxoset` / `shunspent` / `meta`| `[C-UtxoBulkLoad]`             | one streaming pass after HistoryIndexBuild | n/a — not started when HistoryIndexBuild is live |
| `PHASE_A_READY`                 | end of Phase A                 | once                                    | preserved         |
| `PHASE_B_READY`                 | end of Phase B                 | once                                    | preserved         |
| `PHASE_C_READY`                 | end of `[C-ValidateAndCommit]` | once, on success                        | not set mid-Phase-C |
| `FAST_SYNC_IN_PROGRESS`         | start of Phase C               | once                                    | preserved         |

The critical question: **is it safe to keep `headers`/`txnum2txhash`/`blkinfo`/`shist`/`txhash2txnum` writes from heights `[0, N]` across a restart**, provided we verify those heights are still canonical?

Yes, **if and only if** we also know:
1. The prefix-sum `txNum0` at height `N+1` so the next main-scan iteration assigns txNums without a full recount.
2. The block hash Phase A captured at height `N` is still canonical per bitcoind. (If it's orphaned, the entries we wrote are on a dead chain and must be unwound — which the existing crash-wipe path handles.)
3. Phase A's per-height prefix sum + hash tables are reconstructable at startup. Today they're derived from `.paseg` files; on resume we need them without re-running Phase A.

Points (1) and (2) argue for a manifest. Point (3) is the meatier design choice.

---

## 4. Proposed state model

Add a new durable side-manifest: `phase_c_progress_manifest.json`.

### 4.1 Schema (v1)

```jsonc
{
  "schema_version": 1,
  "fast_sync_run_id": "b8f2c91e-...-uuid-v4",
  "snapshot_base_height": 946362,
  "snapshot_base_hash":   "00000000000000000000f248cf77f19188cce556c10a644209f4a0b2f9bcdea1",
  "start_height": 0,
  "last_completed_height": 740000,
  "last_completed_block_hash": "0000000000000000000745cc6e...canonical-hash-at-740000",
  "cumulative_txs_written": 942113502,
  "last_txnum_assigned":    942113502,
  "checkpointed_at_unix":   1745601234,
  "writer_config": {
    "in_flight_depth": 256,
    "rocksdb_opts_version": 1
  }
}
```

Field notes:

- `fast_sync_run_id` — a UUID minted when Phase C first starts. Persists across checkpoints for the same run. Used to detect "this manifest is from a prior run that got wiped" when reconciling. Also goes into the `FAST_SYNC_IN_PROGRESS` sidecar so we can cross-check.
- `snapshot_base_*` — binds the manifest to a specific snapshot. If the operator manually kicked off a new sync with a different snapshot, the mismatch triggers crash-wipe.
- `last_completed_height` — resume point. The *next* height to fetch is `last_completed_height + 1`.
- `last_txnum_assigned` — running `txNum` counter at end of `last_completed_height`. Persisted so resume doesn't need to recompute it from the `.paseg` prefix-sum.
- `writer_config.rocksdb_opts_version` — if we change RocksDB tuning in a way that could invalidate in-flight data assumptions, bump this. Mismatch → crash-wipe.

### 4.2 Prefix-sum + per-height-hash persistence

Today `[C-HistoryIndexBuild]` rebuilds `txNum0ByHeight` and `blockHashByHeight` from `.paseg` files at startup. That's fine for a fresh run but blocks resumability because:

- `.paseg` files are deleted at `PHASE_C_READY` (`keep_phase_build_artifacts = false`).
- On a borderline-disk run, operators want to delete `.paseg` manually mid-run (we saw this in practice to free 40 GiB during a tight sync).

Proposal: at end of Phase A, **write `phase_a_derived.bin`** — a compact binary artefact containing:

```
struct PhaseADerived {
    uint32_t  schema_version;    // = 1
    uint32_t  end_height;        // authoritative end
    uint64_t  total_tx_count;
    uint64_t  crc32;
    // followed by:
    //   uint64[end_height + 1]  txNum0ByHeight
    //   uint256[end_height + 1] blockHashByHeight
};
```

Size on mainnet: `(8 + 32) × 950,000 ≈ 36 MiB`. Small. Writing at `PHASE_A_READY` is cheap (<1s).

Once `phase_a_derived.bin` exists:

- `[C-HistoryIndexBuild]` startup reads it directly instead of scanning `.paseg`. Faster boot path.
- `.paseg` files become safe to delete at `PHASE_B_READY` (they're no longer needed for anything downstream). Frees disk earlier in the pipeline.
- Reorg recovery still works — it reads `blockHashByHeight` out of the derived artefact the same way.

`.paseg` files then serve only Phase B's RunGen + BulkIngest, which is their originally-designed purpose.

### 4.3 `FAST_SYNC_IN_PROGRESS` sidecar gets two new fields

```
mode: "clean" | "resumable"
run_id: "<uuid>"
```

- `clean` = the legacy behaviour. On restart → `performFastSyncCrashWipe`.
- `resumable` = a progress manifest exists and passed its last validation. On restart → attempt resume path.

The controller writes `resumable` every time it checkpoints successfully and downgrades to `clean` if any pre-checkpoint invariant fails (snapshot orphaned, last-completed hash non-canonical, etc.). This makes the crash-wipe fall-through path the default if anything looks off.

---

## 5. Checkpoint protocol

### 5.1 Cadence

Checkpoints fire on whichever comes first:

- **Every `kCheckpointBlockInterval` blocks written** (default 1000). At 10 blk/s this is every ~100s of wall time.
- **Every `kCheckpointTimeInterval` seconds of wall time** (default 300 = 5 min). Guarantees a checkpoint exists even during slow regions (e.g., the tx-dense 2022–2025 window).

Both tunable via Options.

### 5.2 Write sequence

To be safe, a checkpoint commits in this order:

1. **Drain the completed-blocks buffer** up to the intended checkpoint height. Ensures no in-flight blocks straddle the checkpoint boundary.
2. **Flush relevant CF memtables** with `db->Flush(WriteOptions{}, {headers, txnum2txhash, blkinfo, shist, txhash2txnum})`. Makes the writes durable; cheap because fast-sync-mode buffers are 256 MiB and rarely need full flush.
3. **Write `phase_c_progress_manifest.json.tmp`** with the new fields, fsync, rename-over-old.
4. **Update the `FAST_SYNC_IN_PROGRESS` sidecar** `mode: "resumable"` (idempotent if already set).
5. **Emit a log line** at info level: `[C-HistoryIndexBuild] checkpoint: h=%d, txNum=%d, %dms elapsed`.

If step 2 fails, abort the checkpoint but don't abort the run (we'll try again at the next interval). If step 3 fails, same. If steps are interleaved by a crash, `phase_c_progress_manifest.json` is either the old valid one or the new valid one — never a partial write, because rename is atomic within a filesystem.

### 5.3 What we don't checkpoint

- `completed` (the in-memory reorder buffer). Discarded on restart; heights in the buffer are re-fetched.
- `inFlightCount`. Irrelevant across restart.
- Anything in the write batch that hasn't been committed. The batch is flushed *before* the checkpoint.

---

## 6. Resume protocol

On fresh boot with `FAST_SYNC_IN_PROGRESS = resumable`:

1. **Load `phase_c_progress_manifest.json`.** If missing or schema mismatch → downgrade to crash-wipe.
2. **Validate writer_config.rocksdb_opts_version** matches the current compiled version → else crash-wipe.
3. **Validate snapshot base is still canonical:**
   ```
   hdr = bitcoind.getblockheader(snapshot_base_hash)
   if hdr.confirmations < 0: crash-wipe   // orphaned
   if hdr.height != snapshot_base_height: crash-wipe  // someone's lied
   ```
4. **Validate last-completed is still canonical:**
   ```
   canonical_hash_at_last = bitcoind.getblockhash(last_completed_height)
   if canonical_hash_at_last != last_completed_block_hash:
       // reorg in the completed range — in theory recoverable but the
       // existing reorg-recovery path works against Phase A's endHeight,
       // not a mid-scan checkpoint. Safer to crash-wipe for v1.
       crash-wipe
   ```
5. **Load `phase_a_derived.bin`.** If missing / corrupt → crash-wipe.
6. **Construct the builder with resume state:**
   - `startHeight = last_completed_height + 1`
   - In-memory `txNum0ByHeight` + `blockHashByHeight` from `phase_a_derived.bin`
   - `cumulativeTxsWritten = cumulative_txs_written` from manifest
   - `nextWriteHeight = last_completed_height + 1`
7. **Run the existing pre-flight reorg check** at Phase A endHeight against snapshot base hash. This is the existing safety check — resume doesn't skip it. If it fires reorg recovery, we enter the existing recovery path with all its retry budgeting.
8. **Resume `pumpFetches()`** normally. The main scan doesn't know or care it's resuming — from its perspective, `startHeight` just happens to not be zero.

On any step 1–5 failure, fall through to the existing `performFastSyncCrashWipe`. Retry budget semantics are unchanged (one crash-wipe allowed per install session).

---

## 7. Invariant safety arguments

### 7.1 Why keeping partial `headers`/`txnum2txhash`/`blkinfo`/`shist`/`txhash2txnum` is safe

Each of those CFs is written per-block with monotonically-increasing height. If we resume from `last_completed_height + 1` and canonical-validate `last_completed_height`, every entry at `h ≤ last_completed_height` is on the canonical chain. The main scan from `last_completed_height + 1` onward will write entries at heights we haven't touched. No conflict.

### 7.2 Why keeping partial `txhash2txnum` additions is safe

Phase B bulk-ingests `txhash2txnum` for all heights `[0, Phase_A_endHeight]` before Phase C starts. `[C-HistoryIndexBuild]` then *adds more* entries for heights that were gap-filled between Phase A's endHeight and the snapshot base (if any). In practice this range is tiny (snapshot is above Phase A endHeight only if the operator re-dumped at a higher height, rare).

For the resume case: Phase B's bulk-ingest is the one that's "large"; gap-fill additions during HistoryIndexBuild are small and bounded. Partial gap-fill entries are also safe to keep if their heights are in the already-validated canonical range.

### 7.3 What must not happen

- **Never resume past a reorg.** The last-completed canonical check guarantees this.
- **Never resume with a stale `phase_a_derived.bin`.** The `fast_sync_run_id` + Phase A endHeight match in the derived header prevents this.
- **Never resume with partial batch state.** The checkpoint flushes the batch before writing the manifest; on restart, there's no pending batch to reconcile.

### 7.4 What we accept as failure modes

- **A reorg in the already-completed range triggers crash-wipe.** In theory we could rewind the canonical tail and keep the clean prefix, but this is complex and deep reorgs are rare. Crash-wipe + restart is acceptable; the retry budget is still 1 so a user doesn't lose data on a single unlucky reorg.
- **Disk corruption between checkpoint and restart could wedge resume.** The `crc32` in `phase_a_derived.bin` + manifest validation catches this; fall-through is crash-wipe.

---

## 8. Implementation plan

Three landing commits after this design doc:

### 8.1 Commit A — `phase_a_derived.bin` artefact

- Write `phase_a_derived.bin` at `PHASE_A_READY`. Cover Phase A completion path in `Controller::phaseAFinished` (or equivalent). Binary format with CRC.
- `[C-HistoryIndexBuild]::start` loads `phase_a_derived.bin` if present; falls back to `.paseg` scan if missing (compatibility with existing runs, emits a warning).
- `.paseg` deletion moves from `PHASE_C_READY` to `PHASE_B_READY` (now that derived data is separate).
- Reorg recovery reads from derived data instead of per-run caches. No semantic change.

Tests: new unit test for `phase_a_derived.bin` round-trip including CRC corruption detection.

### 8.2 Commit B — checkpoint write path

- Add `phase_c_progress_manifest.json` schema + atomic write helper in `Storage`.
- Extend `[C-HistoryIndexBuild]` main scan to call `checkpoint()` on cadence. Wire cadence to new Options.
- Update `FAST_SYNC_IN_PROGRESS` sidecar to carry `mode` + `run_id`.

Tests: integration test that checkpoints mid-run, compares pre-checkpoint and post-checkpoint state, asserts atomicity by injecting kills between steps.

### 8.3 Commit C — resume path

- `Storage::inspectFastSyncState()` returns `{clean, resumable, absent}` based on sidecar + manifest presence.
- Controller branches at startup: `resumable` → `attemptFastSyncResume()`; fall-through to `performFastSyncCrashWipe` on any validation failure.
- `[C-HistoryIndexBuild]` constructor gains a `startFromCheckpoint(manifest)` path that skips the usual prefix-sum build and uses pre-validated state.

Tests:
- End-to-end: start a sync on regtest, kill mid-HistoryIndexBuild, restart, assert resume completes with identical final DB state to a non-interrupted run.
- Reorg during paused state: between kill and restart, invalidate a block in the completed range, assert crash-wipe triggers instead of unsafe resume.
- Stale manifest: corrupt manifest, assert crash-wipe.
- Stale `phase_a_derived.bin`: corrupt the CRC, assert crash-wipe.

---

## 9. Open questions

- **Per-CF vs unified flush** — do we flush all hot CFs at each checkpoint, or only those that were written to since the last checkpoint? Unified is simpler; per-CF saves cycles. Defer to implementation measurement.
- **Cadence defaults** — 1000 blocks + 5 min. Is this too aggressive or too conservative? Benchmarking with the next mainnet run will tell us.
- **Checkpoint compression** — the manifest is tiny (<1 KiB); no compression needed. `phase_a_derived.bin` at 36 MiB is also small enough not to need compression.
- **Should `[C-UtxoBulkLoad]` become resumable too?** I've tentatively said no (§2 non-goals) but if the streaming reader can expose a byte offset, we could checkpoint on coin-count boundaries and save another 15-30 min worst case. Follow-up investigation.

---

## 10. Relationship to the retry helper

Commit `1e97f0f` on this branch covers **RPC-layer transient retries** — the most frequent cause of mid-Phase-C aborts. This design covers **everything else** — operator stops, OOM, crashes, hardware. Both layers should be present:

- Retry helper handles 95th-percentile transient failures *without* a process restart.
- Resume handles the long tail *after* a process restart.

They compose: if retries exhaust, `finishWithError` fires with "budget exhausted", the process exits or falls back to strict replay, and on the next boot the resume path can pick up from the last checkpoint provided the failure class wasn't one that requires crash-wipe (snapshot orphan, reorg deeper than the completed range).
