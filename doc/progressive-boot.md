# Progressive Boot Mode — Operator Guide

Fulcrum supports two boot modes, selected via the `progressive_boot_mode`
config option:

- **`strict`** *(default)* — legacy block-by-block replay from genesis. Slow
  but dependency-free. Matches Fulcrum's historical behaviour; this is the
  conservative default.
- **`progressive`** — phased pipeline with snapshot-driven Phase C. Fast
  cold-boot from genesis; requires bitcoind v25+ with the `dumptxoutset` RPC.
  Opt-in via `progressive_boot_mode = progressive`.

This document is the operator reference for progressive mode: what it does,
what it needs, how to monitor it, and what to do when it goes wrong.

---

## 1. The pipeline at a glance

A cold progressive boot moves through five named phases:

| Phase | Log tag | What it does |
|-------|---------|--------------|
| **Phase A** — block capture       | `[A-BlockCapture]`       | Append-only capture of raw blocks into per-shard segment files under `{datadir}/phase_a_segments/`. Produces durable, crash-resumable input for Phase B. |
| **Phase B** — txhash index ingest | `[B-*]`                  | Processes Phase A segments: generates run files (`[B-RunGen]`), merges shards (`[B-ShardMerge]`), bulk-ingests into the canonical `txhash2txnum` / `txnum2txhash` indexes (`[B-BulkIngest]`). Sets `PHASE_B_READY` on completion. |
| **Phase C** — snapshot fast-sync  | `[C-SnapshotAcquisition]`, `[C-HistoryIndexBuild]`, `[C-UtxoBulkLoad]`, `[C-TipCatchup]`, `[C-ValidateAndCommit]` | Drives bitcoind's `dumptxoutset` RPC (auto-dump) or consumes an operator-provided snapshot, bulk-loads the UTXO set, builds the spend-state indexes, validates, and atomically flips `PHASE_C_READY`. |
| **Tip catch-up**                  | `[C-TipCatchup]` / `[C-Strict]` | Traditional `addBlock()` replay from `snapshot_height + 1` to the current bitcoind tip. |
| **Up-to-date**                    | `up-to-date`             | RPC server binds, begins serving clients. |

**Server binding gate**: in progressive mode, Fulcrum does **not bind the RPC
port** until `PHASE_C_READY` is set. Pre-bind connections are refused at the
TCP layer. Configure client retry logic to tolerate connection-refused during
a cold boot. The HTTP stats/progress endpoint (`stats = <host:port>`) is
unaffected and is the canonical pre-Phase-C monitoring surface.

---

## 2. Requirements

### Strict mode (default)

- Only `bitcoind` + RPC auth. No `dumptxoutset`, no shared dir. Slower
  (full sequential replay from genesis) but dependency-free.

### Progressive mode (opt-in)

- **bitcoind v25 or newer** with the `dumptxoutset` RPC enabled. Fulcrum
  drives this RPC itself (`fastsync_auto_dump = true`, the default in
  progressive mode) or consumes a pre-produced snapshot file
  (`fastsync_snapshot_path`).
- **Shared writable directory** at `fastsync_dump_dir` (default
  `{datadir}/fastsync/`) — bitcoind writes the snapshot there, Fulcrum
  reads it back. Both containers must mount this path with read-write
  access at the same absolute path.
- **RPC auth** to bitcoind (`bitcoind = host:port` + `rpcuser` / `rpcpassword`
  or `rpccookie`).

---

## 3. Config cheat sheet

Minimal progressive-mode config (cold boot from genesis):

```conf
# Required
datadir = /data
bitcoind = bitcoind-host:8332
rpcuser = fulcrum
rpcpassword = <secret>

# Listen (bound only at PHASE_C_READY)
tcp = 0.0.0.0:50001

# Opt in to progressive mode (default is `strict`)
progressive_boot_mode = progressive

# Auto-dump (Fulcrum drives dumptxoutset itself, default true)
fastsync_auto_dump = true
fastsync_dump_dir = /shared         # must be RW in both containers
fastsync_dump_timeout_secs = 7200   # generous for mainnet

# Snapshot tip offset. Anchors the UTXO snapshot N blocks below bitcoind's live tip
# so tip-level reorgs can't orphan it during the (30–60 min on mainnet) fast-sync
# window. Strict replay catches up the buffered tail via addBlock() after
# PHASE_C_READY — which has full reorg-detection machinery. Default 100 blocks
# ≈ 17 hours of chain depth on mainnet. Verified working on bitcoin-core v30
# mainnet; soft-falls-back to `dumptxoutset latest` on chains where rollback is
# refused (e.g., testnet4). Set 0 to anchor at live tip (not recommended).
fastsync_tip_offset = 100

# Operator-facing monitoring (HTTP JSON; always available, no bind-gate)
stats = 127.0.0.1:8080

# Progress log cadence: one line per N blocks for [A-BlockCapture],
# [B-TxhashIndex], [C-HistoryIndexBuild], [C-TipCatchup]. 0 disables.
log_progress_interval = 1000

# Cleanup of progressive-mode build artifacts. Both default to false (delete).
# Set to true ONLY if you need the intermediates for forensics, debugging, or
# sharing the snapshot with another Fulcrum instance.
# keep_phase_build_artifacts = false   # preserves phase_a_segments/, phase_b_runs/, phase_b_merged/
# keep_fastsync_snapshot     = false   # preserves {fastsync_dump_dir}/utxo.dat after PHASE_C_READY
```

For strict mode, omit all `fastsync_*` keys and set:

```conf
progressive_boot_mode = strict
```

---

## 3b. Build-artifact cleanup

Progressive-mode boots generate a few GiB of intermediate build artifacts under the
datadir:

| Path                                   | Producer       | Consumer                              | Cleanup boundary |
|----------------------------------------|----------------|---------------------------------------|------------------|
| `phase_a_segments/`                    | Phase A        | Phase B run-gen + PhaseC-HistoryIndexBuild pre-pass | PHASE_C_READY |
| `phase_b_runs/`                        | Phase B        | Phase B shard-merge                   | PHASE_B_READY    |
| `phase_b_merged/`                      | Phase B        | Phase B bulk-ingest                   | PHASE_B_READY    |
| `phase_b_run_manifest.json`            | Phase B        | Phase B                               | PHASE_B_READY    |
| `phase_b_merge_manifest.json`          | Phase B        | Phase B                               | PHASE_B_READY    |
| `{fastsync_dump_dir}/utxo.dat`         | dumptxoutset   | PhaseC-UtxoBulkLoad                   | PHASE_C_READY    |

On mainnet these can total tens of GiB. Fulcrum **deletes them by default** once each
phase marker is set. Two config options let operators preserve them:

- `keep_phase_build_artifacts = true` preserves `phase_a_segments/`, `phase_b_runs/`,
  `phase_b_merged/`, and their manifests. Default `false`.
- `keep_fastsync_snapshot = true` preserves `utxo.dat` after PHASE_C_READY (the `.partial`
  intermediate is always deleted). Default `false`.

Typical reasons to opt in:

- **Debugging a failed sync** — keep the segments around so you can re-run Phase B
  manually or inspect the shard files.
- **Sharing the snapshot** — set `keep_fastsync_snapshot = true`, point other Fulcrum
  instances at that `utxo.dat` via `fastsync_snapshot_path`, skip their auto-dump
  entirely.
- **Forensics** — a production incident wants a frozen copy of the build intermediates.

Note that setting these flags post-facto (after PHASE_B_READY / PHASE_C_READY has already
been flipped and the corresponding cleanup fired) does **not** resurrect already-deleted
files. The flags must be set before the relevant phase completes.

---

## 4. Monitoring progress

### HTTP `/progress` endpoint

`GET http://{stats_host}:{stats_port}/progress` returns a concise JSON blob:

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

`phase` values progress through:

- `Bootstrap`              — just started, no blocks captured yet
- `PhaseA-BlockCapture`    — capturing raw blocks
- `PhaseB-TxhashIndex`     — building txhash index
- `PhaseC`                 — snapshot fast-sync (umbrella; see logs for sub-phase)
- `PhaseC-TipCatchup`      — PHASE_C_READY set, catching up from snapshot height
- `UpToDate`               — fully synced

This endpoint is available **immediately** when the stats server starts —
independent of the RPC-server bind gate.

### Log tags

Each phase emits a `[Tag]` prefix on its log lines. For sub-phase
granularity beyond what `/progress` exposes, grep the log:

```bash
docker logs fulcrum | grep -E '\[A-|\[B-|\[C-'
```

Per-1000-block progress pings include height, blocks/sec, txs/sec, and
block-date where relevant. Disable pings with `log_progress_interval = 0`.

### Full stats

`GET /stats` returns the full internal state dump (RocksDB stats, subs
mgr, controller state, etc.). Useful for deep-dive debugging; less useful
for routine monitoring — use `/progress` for that.

---

## 5. Crash recovery

Fulcrum auto-recovers from a fast-sync crash **once** per datadir:

- **First crash** (between `[C-HistoryIndexBuild] build-out` and
  `[C-ValidateAndCommit] PHASE_C_READY set`): on the next boot, Fulcrum
  detects the stale `FAST_SYNC_IN_PROGRESS` marker, emits a `Warning()`,
  wipes the DB + Phase A segments + manifests + partial dump files, and
  retries from zero. The retry counter is stored in
  `{datadir}/.fast_sync_retry_count`.
- **Second crash at the same marker**: fatal operator-facing error. The
  log prints the wipe command, sidecar path, and a `progressive_boot_mode
  = strict` fallback suggestion. Fulcrum exits; restart requires manual
  intervention.

**Mode switch after a crash**: if you set `progressive_boot_mode = strict`
after a progressive-mode crash, the next boot wipes the datadir one final
time (strict never sets `FAST_SYNC_IN_PROGRESS`, so no retry-counter loop
risk) and proceeds with a clean block-by-block replay.

Phase A or Phase B crashes (no `FAST_SYNC_IN_PROGRESS` marker) are
resumable without wipe: Phase A segments persist; Phase B rebuilds from
segments; neither invalidates the other.

### Reorg-caused exit (code 42)

A narrower failure mode that looks scary but recovers automatically with auto-restart configured:

If a chain reorg orphans the snapshot base block mid-pipeline and the in-memory reorg-recovery routine can't patch the prefix-sum (e.g., reorg deeper than 100 blocks, or bitcoind's chainstate temporarily rejects rollback), Fulcrum emits a loud operator-facing warning and exits with code **42**:

```
[C] Phase B's txhash2txnum entries may contain orphan-chain tx hashes that
strict replay cannot overwrite... Leaving FAST_SYNC_IN_PROGRESS marker set
and exiting — on next boot the crash-wipe path will auto-rebuild the
fast-sync pipeline from canonical data. Restart Fulcrum to proceed (if
docker-compose/systemd auto-restart is enabled, this happens automatically).
```

Exit 42 is distinct from both a normal exit (0) and a generic failure: it means "please restart me, I can recover cleanly on next boot." Docker-compose `restart: always` / `restart: unless-stopped`, systemd `Restart=on-failure`, or any other supervisor will auto-restart and the crash-wipe path on boot handles the rest. The retry budget from the first crash still applies — a second reorg-caused exit without an intervening successful PHASE_C_READY triggers the manual-wipe fatal error.

**Probability context:** on mainnet, a reorg that both orphans the `fastsync_tip_offset`-anchored snapshot base AND defeats in-memory recovery is empirically very rare (the offset pushes the anchor ~17 hours deep; mainnet's deepest post-2014 reorg is 6 blocks). Testnet4/signet are much more prone.

---

## 6. Troubleshooting

### "snapshot fast-sync could not start" at startup

Fulcrum couldn't fire `dumptxoutset`. Common causes:

1. **bitcoind < v25** — upgrade, or switch to `progressive_boot_mode = strict`.
2. **`fastsync_dump_dir` not writable by bitcoind** — in docker, confirm
   the volume is mounted RW (`:rw`, not `:ro`) in *both* the bitcoind and
   Fulcrum containers, at the same absolute path.
3. **Cross-host deployment with no shared filesystem** — bitcoind writes
   to its own filesystem; Fulcrum must see that same file. Add a shared
   volume, or set `fastsync_auto_dump = false` + pre-produce the snapshot
   manually via `bitcoin-cli dumptxoutset /path/on/shared/vol/utxo.dat
   latest` and point `fastsync_snapshot_path` at it.

### Warning: "`dumptxoutset rollback` failed... Falling back to `dumptxoutset latest`"

Example log:

```
[C-SnapshotAcquisition] `dumptxoutset rollback` failed: "Could not roll
back to requested height.". Falling back to `dumptxoutset latest` — snapshot
will be anchored at current tip instead of the requested tip-offset depth.
Fast-sync will proceed but with the old reorg-race risk at the tip. To fix
the root cause: check that bitcoind's chainstate is fully synced
(`getchainstates`), that no blocks are pruned in the offset range, and
that no recent `invalidateblock` operation left bitcoind in a
half-validated state. Then set fastsync_tip_offset back to its configured
value and retry.
```

**This is a warning, not a failure** — the sync proceeds. The snapshot is just anchored at bitcoind's live tip (what you'd get with `fastsync_tip_offset = 0`) rather than the deeper anchor you configured. Fast-sync completes normally.

**Known causes:**

- **testnet4**: bitcoin-core v30 testnet4 refuses `dumptxoutset rollback` with arbitrary explicit targets, likely due to the chainparams-declared assumeutxo snapshot height. Verified working on bitcoin-core v30 mainnet; testnet4 users should expect this warning on every run.
- **bitcoind mid-IBD or background-validation**: bitcoind's active chainstate is below the requested rollback target (e.g., running `getchainstates` shows chainstate `blocks < headers`). Wait for bitcoind to catch up and retry.
- **Pruned node with pruning depth shallower than `fastsync_tip_offset`**: either reduce the offset, or accept the soft-fallback.
- **Leftover state from a recent `invalidateblock`/`reconsiderblock`**: restart bitcoind to clear transient internal state.

If you can't root-cause it but the soft-fallback's behaviour is acceptable, set `fastsync_tip_offset = 0` explicitly to silence the warning.

### "FAST_SYNC_IN_PROGRESS marker is still set after 1 auto-wipe retry attempt(s)"

Two crashes in a row. The log above this line contains the root cause for
the second crash — fix that first, then wipe **both** the DB subdir and the
retry sidecar:

```bash
rm -rf /path/to/datadir/fulc2_db
rm -rf /path/to/datadir/phase_a_segments
rm -f  /path/to/datadir/phase_a_manifest.json \
       /path/to/datadir/phase_b_manifest.json \
       /path/to/datadir/phase_c_manifest.json
rm -f  /path/to/datadir/.fast_sync_retry_count   # IMPORTANT: or next crash fatal-exits immediately
```

> **Gotcha**: if you wipe only `fulc2_db/` (thinking "that's the DB") and
> leave the `.fast_sync_retry_count` sidecar in place, the next
> progressive boot will fatal-exit on the first crash because the stale
> retry count is already at 1. Always remove the sidecar alongside any
> manual wipe.

Or switch to strict mode to bypass fast-sync entirely — strict mode
wipes the sidecar itself on boot when it detects a stale
`FAST_SYNC_IN_PROGRESS` marker.

### RPC port refuses connections

Expected pre-`PHASE_C_READY`. Check `/progress`; if `phase_complete: false`,
Fulcrum hasn't finished Phase C yet and the RPC port is deliberately
unbound. Wait for `phase: UpToDate` (or at least `phase_complete: true`).

### `--dump-sh` produces an empty file

`--dump-sh` iterates the scripthash index, which is only fully populated
after `PHASE_C_READY`. `--dump-sh` defers the dump until the first
`upToDate` signal — if you don't see the `Dump:` log line yet, Phase C
hasn't completed. Check `/progress`.
