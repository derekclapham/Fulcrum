# Phase Logging + Naming Convention Spec

**Status:** proposal, pre-implementation.
**Target:** Fulcrum upstream PR introducing a consistent progress-log format across every sync
phase, a log-level discipline matching Fulcrum's existing `Quiet / Debug / Trace` levels, and a
structured naming convention that scales to Phase C's new fast-sync sub-steps without ambiguity.

---

## 1. Goal

Produce a logging experience where an operator running Fulcrum at the default log level sees:

- Exactly one "I'm alive and here's roughly where I am" line per ~1000 blocks during every long
  replay / capture / index phase.
- Each such line shows **block height, block date, rate in blocks/sec and txs/sec**, in the
  same format Phase A and the traditional Phase C replay already use.
- No per-block or per-record spam at the default level.
- Verbose operator diagnostics available via the existing `--debug` / `--trace` flags without
  polluting the default output.

Secondary goal: fix the naming sprawl we've accumulated across Phase A / B / C work (traditional
vs progressive vs fast-sync vs Stage 2 auto-dump vs the FAST-C.1..6 sub-steps) so that every log
line, every comment, and every spec can reference a phase/sub-step by the same name.

---

## 2. Today's state (audit)

### 2.1 What already logs the right way

Two code paths produce the format we want to standardise on:

**Traditional Phase C replay** (`Controller.cpp`, `StateMachine::process_DownloadingBlocks`
around line 5674):

```
Block height 750000, 87.3%, 1523 blocks/sec, 4821 txs/sec, 82.5 MB/sec [Blk: 2022-11-14 09:22:41]
```

Driven by `progressIntervalBlocks = 1000` (hardcoded) and emitted via `Log()` (INFO level).
Uses `formatRate()` to pretty-print rates (auto-scales to per-min / per-hour when slow) and
`formatBlockDateSuffix()` to pull the block time out of the stored header.

**Phase A / B recovery progress** uses a percentage-based progress ping:

```
Phase A recovery progress: 42.3% (13 / 31 files, 2.4 GB / 5.7 GB)
Phase B recovery progress: 67.1% (...)
```

Reasonable during recovery (work is file-sized), but inconsistent with block-indexed progress
elsewhere.

### 2.2 What logs the *wrong* way

All three of these run during a healthy progressive-fast sync and were noticed while
operationally watching testnet4 and signet smoke runs:

**FAST-C.3 progress ping** (`Controller.cpp` around 2513):

```
FAST-C.3 progress: block 131960 / 131964
```

No rate, no block date, no percent, no tx count. Fires once per some internal cadence.

**FAST-C.2 progress ping** (`Controller.cpp` around 2669):

```
FAST-C.2 progress: 4831250 / 14024931 UTXOs (34.5%)
```

UTXO-indexed, not block-indexed. Right for FAST-C.2 conceptually, but the format doesn't line up
with the others and there's no rate.

**`applyFastSyncBlock` per-block debug spam** (emitted at `Debug` level — triggered by
`debug=true`):

```
applyFastSyncBlock: entry height=269867 txNum0=27326487 nTxs=1013 headersDRA.numRecords=269867
applyFastSyncBlock: entry height=269868 txNum0=27327500 nTxs=999  headersDRA.numRecords=269868
... (repeats 130000+ times)
```

On signet that's 270k+ lines. The user operator sees it as "noise"; the dev diagnosing a bug
sees it as "critical breadcrumbs". The current level (`Debug`) is wrong for both audiences
because `debug=true` is the only knob they both turn on.

Similarly, `(Debug) rmTxsInHashXTxs: removed 0 entries in 0.002 msec` and
`(Debug) Phase A adaptive inflight: target=256 ...` run into the thousands-per-minute range at
`debug=true`.

### 2.3 Naming sprawl

We've accumulated a lot of names for related things and they show up inconsistently:

| Concept | Current names in code + docs |
|---|---|
| Phase A capture | "Phase A", "phase_a", "sharded capture", "progressive Phase A fast-path" |
| Phase B index | "Phase B", "phase_b", "txhash -> height", "phase_b_txh" |
| Traditional Phase C | "Phase C", "Phase C strict replay", "progressive Phase C", "runPhaseCProgressivePipeline" |
| Fast-sync Phase C | "Phase C fast-sync", "snapshot fast-sync", "progressive-fast", "FAST-C.x" |
| Fast-sync snapshot acquisition | "FAST-C.1", "auto-dump", "Stage 2", "dumptxoutset RPC orchestration" |
| Fast-sync UTXO load | "FAST-C.2", "bulk-load", "UTXO bulk-load" |
| Fast-sync history build | "FAST-C.3", "history-index build", "Option δ builder" |
| Fast-sync validate + commit | "FAST-C.6", "validation", "PHASE_C_READY commit" |
| Tip catch-up | "FAST-C.5" (not impl), "tip catch-up", "traditional addBlock hand-off" |

That's ~20 distinct names for ~5 distinct things. Logs and commits use these interchangeably.

---

## 3. Proposal — Naming convention

### 3.1 Principles

1. **Phase letters (A/B/C/D) stay.** They're already in the public spec, on-disk manifests
   (`PHASE_A_READY`, `PHASE_B_READY`, `PHASE_C_READY`), and the existing user-visible log output.
   No churn.
2. **Sub-steps use dotted numeric suffixes** (A.1, C.3, …). Matches the `FAST-C.N` suffix we've
   been using informally.
3. **Mode (when Phase C has one) goes in a dedicated suffix**, not in the phase name itself.
   "Phase C strict" vs "Phase C fast" are modes; both run under "Phase C".
4. **Every log line gets a bracketed tag** `[A]`, `[B]`, `[C]`, `[C.1]`, `[C.3]`, etc. The tag
   is the first token after the timestamp/level/thread prefix. Grepping by phase becomes trivial.

### 3.2 Phases — canonical names

Each phase has two forms, and they're designed to be **mechanically derivable from each
other** — the log tag is just the canonical name with the `Phase` prefix stripped and wrapped
in brackets. No decoder ring needed to go between them.

| Log tag | Canonical name | Role |
|---|---|---|
| `[A-…]`          | `PhaseA-…`          | Phase A: block capture. Sub-tags in §3.3. |
| `[B-…]`          | `PhaseB-…`          | Phase B: `txhash → height` index. Sub-tags in §3.3. |
| `[C-…]`          | `PhaseC-…`          | Phase C: canonical indexes. Two paths; sub-tags in §3.3. |
| `[D-TipServing]` | `PhaseD-TipServing` | Phase D: serve Electrum-protocol RPCs + follow tip. No sub-structure. |

Both Phase A and Phase B have multiple internal steps; operators benefit from sub-tags for
grep-by-step as much as Phase C does. The sub-tag tables in §3.3 cover every phase that has
internal sub-structure.

**Usage:**
- **Log tag** (`[A-BlockCapture]`, `[C-UtxoBulkLoad]`): every log line's first token after
  level/thread. Self-describing — you never need to look up what `.N` means.
- **Canonical name** (`PhaseA-BlockCapture`): section headings, commit-message subjects,
  first mention in any new doc, code identifiers if they get renamed.

Short/unqualified names like "BlockCapture" are fine in prose within a section where the
phase is already established, but never appear in logs.

### 3.3 Sub-tags

#### Phase A

| Log tag | Canonical name | Description |
|---|---|---|
| `[A-BlockCapture]` | `PhaseA-BlockCapture` | Normal operation: sharded capture of blocks into `.paseg` segments, plus per-1000-block progress pings during replay. |
| `[A-Recovery]`     | `PhaseA-Recovery`     | Startup boot-time scan of existing `.paseg` files to reconstruct checkpoint state. Runs before any fresh capture. |
| `[A-RpaIndex]`     | `PhaseA-RpaIndex`     | Reverse-prefix-address (RPA) index build when `rpa=1`. A Phase-A-adjacent indexing step that emits its own per-block progress pings. |

#### Phase B

| Log tag | Canonical name | Description |
|---|---|---|
| `[B-Recovery]`    | `PhaseB-Recovery`    | Boot-time recovery scan of any prior Phase B state. Fast; mostly error paths. |
| `[B-RunGen]`      | `PhaseB-RunGen`      | Run generation: external-sort run-file creation from `.paseg` scans. |
| `[B-ShardMerge]`  | `PhaseB-ShardMerge`  | Merging sorted runs into per-shard sorted files. |
| `[B-BulkIngest]`  | `PhaseB-BulkIngest`  | Ingesting shard files into the RocksDB meta CF. |
| `[B-TxhashIndex]` | `PhaseB-TxhashIndex` | Umbrella sub-tag for prep / transition / checkpoint housekeeping between sub-steps. Rare; most lines use one of the specific sub-tags above. |

#### Phase C paths

Phase C has two paths: a single-loop **strict replay** and a multi-step **snapshot fast-sync**.

| Log tag | Canonical name | Trigger |
|---|---|---|
| `[C-Strict]` | `PhaseC-Strict` | `progressive_boot_mode=progressive` (default) — sequential `addBlock()` replay. **No sub-steps.** |
| `[C-SnapshotAcquisition]` … `[C-ValidateAndCommit]` | `PhaseC-SnapshotAcquisition` … `PhaseC-ValidateAndCommit` | `progressive_boot_mode=progressive-fast` — snapshot fast-sync. **Five sub-steps**; execution order in §3.4. |

**Snapshot fast-sync sub-steps** (name-based; numbers used in prose for ordering but never in
tags; see §3.4 for migration from the old `FAST-C.x` numbering):

| # | Log tag | Canonical name | Description |
|---|---|---|---|
| 1 | `[C-SnapshotAcquisition]` | `PhaseC-SnapshotAcquisition` | Auto-dump RPC orchestration, snapshot-header validation, base-height resolution, pre-pass gap-fill. Produces the `utxo.dat` file ready for `HistoryIndexBuild` / `UtxoBulkLoad`. |
| 2 | `[C-HistoryIndexBuild]`   | `PhaseC-HistoryIndexBuild`   | Parallel `getblock verbosity=3` scan. Writes headers, txhash2txnum, txnum2txhash, blkinfo, shist. Block-indexed; emits per-1000-block progress. |
| 3 | `[C-UtxoBulkLoad]`        | `PhaseC-UtxoBulkLoad`        | Stream snapshot, resolve txNum via txhash2txnum (populated by `HistoryIndexBuild`), write utxoset + shunspent. UTXO-indexed progress. |
| 4 | `[C-TipCatchup]`          | `PhaseC-TipCatchup`          | Close the gap from `snapshot_height` to live bitcoind tip via traditional `addBlock()` hand-off. Block-indexed progress; shares the `[C-Strict]` rendering format. |
| 5 | `[C-ValidateAndCommit]`   | `PhaseC-ValidateAndCommit`   | Reorg re-check on snapshot base hash; if still in main chain, atomic `PHASE_C_READY` commit. |

**Grep-by-path:**
- `grep '\[C-Strict\]' fulcrum.log` — Phase C strict replay lines only.
- `grep '\[C-[A-Z]' fulcrum.log` — all Phase C fast-sync sub-step lines (matches any
  CamelCased name after `C-`, excludes `C-Strict`).
- `grep '\[C-' fulcrum.log` — every Phase C line regardless of path.
- `grep '\[C-UtxoBulkLoad\]' fulcrum.log` — just one sub-step.

### 3.4 Deprecating old names

This spec renumbers Phase C's fast sub-steps. The old `FAST-C.x` numbers were assigned in
design order before the implementation order solidified, and they've ended up non-sequential
(FAST-C.4 was cut; FAST-C.3 executes before FAST-C.2 because FAST-C.2 depends on it). Moving
to sequential numbering that matches execution order eliminates a class of "which one runs
first?" confusion for new contributors and operators.

**Migration table** (old → new, in execution order):

| # | Old name | New log tag | New canonical name |
|---|---|---|---|
| 1 | FAST-C.1 (snapshot acquisition) | `[C-SnapshotAcquisition]` | `PhaseC-SnapshotAcquisition` |
| 2 | FAST-C.3 (history index build) | `[C-HistoryIndexBuild]`   | `PhaseC-HistoryIndexBuild` |
| 3 | FAST-C.2 (UTXO bulk-load)      | `[C-UtxoBulkLoad]`        | `PhaseC-UtxoBulkLoad` |
| — | (FAST-C.4 — cut) | n/a | n/a |
| 4 | FAST-C.5 (tip catch-up) | `[C-TipCatchup]` | `PhaseC-TipCatchup` |
| 5 | FAST-C.6 (validate + commit) | `[C-ValidateAndCommit]` | `PhaseC-ValidateAndCommit` |

Note the numbers are assigned by execution order and are referenced in prose only — they do
not appear in the tag itself. This avoids the original spec's confusion where `FAST-C.3` ran
before `FAST-C.2`.

Other renames:

| Old | New |
|---|---|
| "Stage 2" / "auto-dump" | sub-concern of `PhaseC-SnapshotAcquisition`, not a separate phase |
| "Phase C fast-sync" (prose) | "Phase C snapshot fast-sync" or just "snapshot fast-sync" |
| "progressive-fast" | **kept** — it's the user-facing config value |
| "progressive Phase A fast-path" | "PhaseA-BlockCapture progressive mode" |
| "strict replay" | "PhaseC-Strict" |

**Spec files** that reference the old `FAST-C.x` names need updating as part of accepting this
proposal:
- `enhancements/01-snapshot-fast-sync-spec.md` — heavy usage of `FAST-C.1` through `FAST-C.6`;
  needs a mechanical rename pass.
- `enhancements/02-phase-b-nTx-index-spec.md` — minor; `FAST-C.3` referenced once or twice.
- `enhancements/00-progressive-pipeline-spec.md` — unchanged (Phase letter names only).

Code-identifier changes (method names, variables) are **out of scope for this spec** — noisy
and mechanical; easier to sequence as a follow-up PR once naming is agreed. This spec only
pins down **human-visible** names (log tags, doc references, commit-message subjects).

---

## 4. Proposal — Log levels

Fulcrum's existing level model (from `src/App.cpp` arg parsing and `src/Logger.h`):

| Level class | How to enable | Typical volume at mainnet |
|---|---|---|
| **Info + Warning/Alert/Critical/Fatal** | **DEFAULT** on release builds — no flags needed. These severity classes always print. | low — phase banners + one progress ping per `log_progress_interval` |
| **Debug** | `-d` / `--debug` once on the CLI, or `debug=true` once in the config file | medium — sub-step diagnostics, batch summaries |
| **Trace** | `-d -d` (double `--debug`), or `debug=true` appearing twice in the config | high — per-block / per-record detail |

Notes:
- **"Default" is not "quiet".** The `-q` / `--quiet` flag only forces Debug output off; it does
  not suppress Info. On release builds it's a no-op (Debug is already off). On debug builds
  (where `verboseDebug=true` by default) `--quiet` does suppress Debug.
- There is no standalone `trace=true` config key. Trace is the second-tier Debug level,
  enabled by the "debug twice" idiom above.
- Per-severity levels (Warning, Alert, Critical, Fatal) are always printed regardless of
  flags — they're output for operator-facing problems, not verbosity tiers.

### 4.1 Level assignment rule

For every log emitted from a sync-phase code path, classify by cadence:

1. **Once per run** (phase start banner, phase complete banner, config dump, mode decision) →
   **Info**. Examples: `[A] capture starting`, `[C.fast.1] auto-dump complete: coins_written=...`.
2. **Once per N blocks where N ≥ configured progress interval** (default 1000) → **Info**.
   The canonical "progress ping" described in §5.
3. **Once per batch / shard / internal heartbeat (sub-1000 block cadence but not per-block)** →
   **Debug**. Examples: `[A] adaptive inflight: target=256 ...`, `[C.fast.3] batch flushed:
   N rows`.
4. **Once per block or finer** → **Trace**. Examples: `[C.fast.3] applyFastSyncBlock: height=...`,
   `[C] rmTxsInHashXTxs: removed 0 entries`.

### 4.2 What moves

Based on the audit in §2.2:

| Log line | Current level | New level | Reason |
|---|---|---|---|
| `applyFastSyncBlock: entry height=...` | Debug | **Trace** | per-block, 130k+ lines/run on signet. Now emitted by `[C-HistoryIndexBuild]`. |
| `rmTxsInHashXTxs: removed N entries` | Debug | **Trace** | fires per tx; volume is per-block × mempool churn |
| `Phase A adaptive inflight: target=...` | Debug | Debug | unchanged — fires per inflight adjustment, not per block. Now prefixed `[A-BlockCapture]`. |
| `addBlock phase avg over 20200 blocks` | Info | **Debug** | internal perf stat, not a progress signal |
| `FAST-C.3 progress: block N / total` (old) | Info | Info but **reformatted** (§5) and retagged `[C-HistoryIndexBuild]` |
| `FAST-C.2 progress: ...` (old) | Info | Info but **reformatted** (§5) and retagged `[C-UtxoBulkLoad]` |
| `confirmedInBlock: Skipped N "unknown" txids ...` | Debug | **Trace** | per-block |

Rule of thumb for future patches: **if the line fires more than ~1 time per second on mainnet at
steady state, it's Trace-level.** No exceptions.

---

## 5. Proposal — Progress-ping format

### 5.1 Target format (single line, Info level)

Existing traditional Phase C replay already nails it:

```
[C.strict] height 750000, 87.3%, 1523 blocks/sec, 4821 txs/sec, 82.5 MB/sec [Blk: 2022-11-14 09:22:41]
```

**All phase replay progress pings emit in this shape:**

```
[TAG] height H, P%, R1 blocks/sec, R2 txs/sec[, R3 addrs/sec][, R4 MB/sec][, R5 UTXOs/sec] [Blk: YYYY-MM-DD HH:MM:SS]
```

Where:
- `[TAG]` is the phase tag (`[A]`, `[C.fast.3]`, …).
- `height H, P%` use existing `formatRate` + percentage calculation.
- Rates are emitted only when the metric makes sense for the phase (see §5.2).
- Rates auto-scale via existing `formatRate()` — slow phases show per-minute or per-hour. No new
  infra needed, the helper already works.
- `[Blk: ...]` uses existing `formatBlockDateSuffix(storage, height)`.

### 5.2 Which rates apply to which phase

| Phase | Units | Rates emitted |
|---|---|---|
| `[A-BlockCapture]` | blocks | blocks/sec, txs/sec, inputs/sec, outputs/sec, MB/sec (size of block bytes captured) |
| `[B-TxhashIndex]` | txs | txs/sec (primary), blocks/sec (derived from .paseg frame advance) |
| `[C-Strict]` | blocks | blocks/sec, txs/sec, addrs/sec, MB/sec (current format — unchanged) |
| `[C-HistoryIndexBuild]` | blocks | blocks/sec, txs/sec — `getblock v=3` is block-indexed |
| `[C-UtxoBulkLoad]` | UTXOs | UTXOs/sec, MB/sec (snapshot bytes consumed). No block height during iteration — snapshot is at a single height. `[Blk: date-of-snapshot]` for context. |
| `[C-TipCatchup]` | blocks | blocks/sec, txs/sec (same format as `[C-Strict]` — it's the same code path under a different tag) |

### 5.3 Percentage denominator

`P%` uses the best-available total:

- `[A-BlockCapture]` — bitcoind tip at start of capture.
- `[B-TxhashIndex]` — total Phase A frame count to process.
- `[C-Strict]` — `sm->endHeight`, as today.
- `[C-HistoryIndexBuild]` — `endHeight - startHeight + 1` (already available in builder).
- `[C-UtxoBulkLoad]` — snapshot `coinsCount` from the header.
- `[C-TipCatchup]` — `bitcoind_tip - snapshot_height`.

### 5.4 One-shot phases (`[C-SnapshotAcquisition]` and `[C-ValidateAndCommit]`)

These two are one-shot — not iterative. They don't need progress pings; they just need clear
start/end banners (all at Info level).

**`[C-SnapshotAcquisition]` — what an operator sees on a healthy run:**

```
[C-SnapshotAcquisition] starting (auto-dump: true, dump_dir: /home/fulcrum/.fulcrum/fastsync)
[C-SnapshotAcquisition] auto-dump: asking bitcoind to write UTXO snapshot to /home/fulcrum/.fulcrum/fastsync/utxo.dat.partial (timeout 7200s, typically 15-45 min on mainnet)
[C-SnapshotAcquisition] auto-dump complete: coins_written=92481324, base_hash=<hash>, path=<path>, elapsed 34m12s
[C-SnapshotAcquisition] snapshot header validated (network=mainnet, utxos=92481324, base_height=899803) [Blk: 2025-09-18 12:04:11]
[C-SnapshotAcquisition] pre-pass gap detected — BlockCapture covers [0, 899800], snapshot at 899803. Fetching nTx for 3 blocks from bitcoind.
[C-SnapshotAcquisition] pre-pass gap filled (heights 899801..899803).
[C-SnapshotAcquisition] complete.
```

**`[C-ValidateAndCommit]`:**

```
[C-ValidateAndCommit] pre-commit reorg check: verifying snapshot base block <hash> is still in the main chain ...
[C-ValidateAndCommit] pre-commit OK (confirmations=17)
[C-ValidateAndCommit] commit: PHASE_C_READY set at height 899803 [Blk: 2025-09-18 12:04:11]
```

### 5.5 Iterative phases — `[C-HistoryIndexBuild]` and `[C-UtxoBulkLoad]`

Both emit per-progress-interval pings at Info level (§5.1 format). `[C-UtxoBulkLoad]` is
UTXO-indexed instead of block-indexed; that's the only structural difference.

**`[C-HistoryIndexBuild]` — block-indexed, same shape as `[C-Strict]`:**

```
[C-HistoryIndexBuild] prefix-sum pre-pass starting (scanning .paseg segments)
[C-HistoryIndexBuild] prefix-sum ready: 14333714 transactions across 131970 blocks (1587ms)
[C-HistoryIndexBuild] main scan starting [0, 899803] with 4 in-flight RPC chain(s)
[C-HistoryIndexBuild] height 100000,  11.1%, 418 blocks/sec, 1622 txs/sec [Blk: 2016-01-21 15:11:08]
[C-HistoryIndexBuild] height 200000,  22.2%, 431 blocks/sec, 1698 txs/sec [Blk: 2017-10-12 03:45:14]
[C-HistoryIndexBuild] height 300000,  33.3%, 445 blocks/sec, 1822 txs/sec [Blk: 2019-02-05 22:17:39]
...
[C-HistoryIndexBuild] complete: 899804 blocks indexed, 58m21s elapsed
```

**`[C-UtxoBulkLoad]` — UTXO-indexed (snapshot is at one height; iteration is over coins, not
blocks). Same per-interval cadence, `kUTXOs/sec` unit:**

```
[C-UtxoBulkLoad] starting: 92481324 coins from /home/fulcrum/.fulcrum/fastsync/utxo.dat at height 899803 [Blk: 2025-09-18 12:04:11]
[C-UtxoBulkLoad] 10000000 / 92481324 coins,  10.8%, 412 kUTXOs/sec, 14.0 MB/sec
[C-UtxoBulkLoad] 20000000 / 92481324 coins,  21.6%, 425 kUTXOs/sec, 14.4 MB/sec
[C-UtxoBulkLoad] 30000000 / 92481324 coins,  32.4%, 431 kUTXOs/sec, 14.6 MB/sec
...
[C-UtxoBulkLoad] sampled validator passed: 100 random utxoset keys round-tripped through txhash2txnum
[C-UtxoBulkLoad] complete: 92481324 UTXOs loaded, 18m42s elapsed
```

The progress-ping cadence for `[C-UtxoBulkLoad]` is driven by the same `log_progress_interval`
knob (§5.6) but interpreted as "every N UTXOs" — `log_progress_interval * 10000` would
produce ~1 ping per 10M UTXOs, roughly matching the 1-ping-per-1000-blocks cadence on mainnet
where blocks average ~100 UTXO deltas. Rate auto-scales via `formatRate`; slow disks will show
`kUTXOs/min` instead of `kUTXOs/sec`.

### 5.6 Config option

New option `log_progress_interval` replaces the hardcoded `progressIntervalBlocks`:

```conf
# Number of blocks between progress-ping log lines during long replay / capture / index
# phases. Set to 0 to disable all per-block-cadence progress pings (phase start/end banners
# still fire regardless).
#
# For phases that iterate over UTXOs rather than blocks (e.g. PhaseC-Fast-UtxoBulkLoad,
# tag [C.fast.3]), the effective cadence is `log_progress_interval * 10000` UTXOs, which
# approximates "one ping per 1000 blocks" on mainnet where an average block contains ~100
# UTXO deltas.
#
# Default: 1000.
log_progress_interval = 1000
```

Corresponding CLI flag: `--log-progress-interval N`.

Validation: `0 || (100 ≤ N ≤ 1000000)`. Below 100 produces overwhelming output; above 1e6
makes the operator think Fulcrum has hung.

Effective for every phase that emits a progress ping (§5.2). Single knob — don't add per-phase
overrides in this PR; operators can decide that's worth doing later if use cases emerge.

---

## 6. Reference — concrete format examples

Mainnet progressive-fast, auto-dump enabled, `log_progress_interval=1000` (default), default
level. Chain tip 899803 at the moment bitcoind writes the snapshot.

```
[A-BlockCapture] starting: range=0..899800, shards=7, workers=7
[A-BlockCapture] height 100000,  11.1%, 521 blocks/sec, 1820 txs/sec, 12.3 MB/sec [Blk: 2016-01-21 15:11:08]
[A-BlockCapture] height 200000,  22.2%, 604 blocks/sec, 2240 txs/sec, 13.8 MB/sec [Blk: 2017-10-12 03:45:14]
...
[A-BlockCapture] complete: 899800 blocks, 1.2B txs, 48m15s elapsed

[B-TxhashIndex] starting: 900 .paseg segments, 2.8B txs to process
[B-TxhashIndex]  42.3% (380 / 900 files, 1.2B / 2.8B txs) [Blk: 2020-06-11 07:19:02]
...
[B-TxhashIndex] complete: 2.8B entries, 12m04s elapsed

[C-SnapshotAcquisition] starting (auto-dump: true, dump_dir: /home/fulcrum/.fulcrum/fastsync)
[C-SnapshotAcquisition] auto-dump: asking bitcoind to write UTXO snapshot to /home/fulcrum/.fulcrum/fastsync/utxo.dat.partial (timeout 7200s, typically 15-45 min on mainnet)
[C-SnapshotAcquisition] auto-dump complete: coins_written=92481324, base_hash=<...>, path=<...>, elapsed 34m12s
[C-SnapshotAcquisition] snapshot header validated (network=mainnet, utxos=92481324, base_height=899803) [Blk: 2025-09-18 12:04:11]
[C-SnapshotAcquisition] pre-pass gap detected — BlockCapture covers [0, 899800], snapshot at 899803. Fetching nTx for 3 blocks from bitcoind.
[C-SnapshotAcquisition] pre-pass gap filled (heights 899801..899803).
[C-SnapshotAcquisition] complete

[C-HistoryIndexBuild] prefix-sum pre-pass starting (scanning .paseg segments)
[C-HistoryIndexBuild] prefix-sum ready: 2800000000 transactions across 899804 blocks (8214ms)
[C-HistoryIndexBuild] main scan starting [0, 899803] with 4 in-flight RPC chain(s)
[C-HistoryIndexBuild] height 100000,  11.1%, 418 blocks/sec, 1622 txs/sec [Blk: 2016-01-21 15:11:08]
[C-HistoryIndexBuild] height 200000,  22.2%, 431 blocks/sec, 1698 txs/sec [Blk: 2017-10-12 03:45:14]
...
[C-HistoryIndexBuild] complete: 899804 blocks indexed, 58m21s elapsed

[C-UtxoBulkLoad] starting: 92481324 coins from /home/fulcrum/.fulcrum/fastsync/utxo.dat at height 899803 [Blk: 2025-09-18 12:04:11]
[C-UtxoBulkLoad] 10000000 / 92481324 coins,  10.8%, 412 kUTXOs/sec, 14.0 MB/sec
[C-UtxoBulkLoad] 20000000 / 92481324 coins,  21.6%, 425 kUTXOs/sec, 14.4 MB/sec
...
[C-UtxoBulkLoad] sampled validator passed: 100 random utxoset keys round-tripped through txhash2txnum
[C-UtxoBulkLoad] complete: 92481324 UTXOs loaded, 18m42s elapsed

[C-TipCatchup] starting: snapshot at 899803, bitcoind tip at 899820 (17 blocks to close)
[C-TipCatchup] height 899820, 100%, 8 blocks/sec, 4100 txs/sec [Blk: 2025-09-18 14:11:30]
[C-TipCatchup] complete: 17 blocks applied, 2s elapsed

[C-ValidateAndCommit] pre-commit reorg check: verifying snapshot base block <hash> is still in the main chain ...
[C-ValidateAndCommit] pre-commit OK (confirmations=17)
[C-ValidateAndCommit] commit: PHASE_C_READY set at height 899803 [Blk: 2025-09-18 12:04:11]

Snapshot fast-sync complete: total elapsed 2h 10m 42s.
```

Same user in `debug=true` sees the above plus (during `[A-BlockCapture]`):

```
[A-BlockCapture] adaptive inflight: target=256, min=14, max=256, pending=0, queued_bytes=0, append_ewma_msec=0.87, decode_ewma_msec=0.02, pressure_level=0
```

and during `[C-HistoryIndexBuild]`:

```
[C-HistoryIndexBuild] batch flushed: 1000 blocks, 2.4M rows, 142ms
```

Same user in `trace=true` sees EVERY per-block line:

```
[C-HistoryIndexBuild] applyFastSyncBlock: height=100000 txNum0=10412308 nTxs=1841 ...
```

---

## 7. Out of scope (for this PR)

- **Renaming code identifiers** (method names, member variables, enum values). The tags and
  prose are the user contract; internal identifiers can churn in a follow-up without affecting
  the public spec.
- **Changing on-disk manifest state strings** (`PHASE_A_READY`, `kPhaseManifestStateCBootstrap`,
  etc.). Those are persistence-layer identifiers; renaming requires a migration path.
- **Structured log output (JSON)**. Fulcrum's logs are line-oriented and operator-parsed today;
  JSON is a much bigger project and orthogonal to this one.
- **Per-phase log-level overrides**. One knob is enough.
- **A Phase D sub-step breakdown.** Phase D is existing "tip serving" and hasn't been touched by
  the fast-sync work; no sub-structure to standardise.

---

## 8. Open items

1. **`formatRate` applicability to `[C.fast.2]`**. UTXO counts are much larger than block
   counts on mainnet (92M vs 900k); verify `formatRate` renders e.g. "421 kUTXOs/sec" cleanly
   or if we need a local variant.
2. **Phase B format**. Current recovery logs are percent-only (no rate). Adding txs/sec
   requires touching the recovery loop; propose doing that but keeping the old format as a
   fallback if the rate source isn't available.
3. **Colour / highlighting of the bracketed tag**. Fulcrum already uses ANSI colour for
   severity; consider colouring `[TAG]` by phase so grep-less scanning is easier. Low priority
   for the PR.
4. **Confirmation from upstream**. Calin (maintainer) may prefer `phase=A` key-value over
   `[A]` bracket style for grep-compatibility with log-aggregators. Propose bracket default,
   accept whichever style is chosen in review.

---

## 9. Relationship to existing specs

- `00-progressive-pipeline-spec.md` — unchanged (phase-letter names only; no sub-step refs).
- `01-snapshot-fast-sync-spec.md` — needs a rename pass as part of accepting this spec:
  sub-steps renumber sequentially per §3.4. The design is unchanged; only identifiers move.
  Commit-message prefix `snapshot-fast-sync: renumber sub-steps per spec 03` suffices.
- `02-phase-b-nTx-index-spec.md` — minor: a single "FAST-C.3 needs this" reference becomes
  "`[C.fast.2]` needs this". Trivial.

Consider adding a one-line **migration note** to the top of spec `01` once this is accepted,
along the lines of:

> This spec was originally authored with non-sequential sub-step numbering (`FAST-C.1..6`, gap
> at 4, execution order not matching numbers). Spec 03 renumbered sub-steps sequentially in
> execution order. Tags in this spec now use the new numbering; PR history retains references
> to the old names for context.
