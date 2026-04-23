# Progressive Boot Mode — Operator Guide

Fulcrum supports two boot modes, selected via the `progressive_boot_mode`
config option:

- **`progressive`** *(default)* — phased pipeline with snapshot-driven Phase C.
  Fast cold-boot from genesis; requires bitcoind v25+ with the `dumptxoutset`
  RPC.
- **`strict`** — legacy block-by-block replay from genesis. Slow but
  dependency-free.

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
TCP layer (not answered with a `METHOD_NOT_READY` JSON-RPC error — that surface
was removed). Configure client retry logic to tolerate connection-refused
during a cold boot. The HTTP stats/progress endpoint (`stats = <host:port>`)
is unaffected and is the canonical pre-Phase-C monitoring surface.

---

## 2. Requirements

### Progressive mode (default)

- **bitcoind v25 or newer** with the `dumptxoutset` RPC enabled. Fulcrum
  drives this RPC itself (`fastsync_auto_dump = true`, the default) or
  consumes a pre-produced snapshot file (`fastsync_snapshot_path`).
- **Shared writable directory** at `fastsync_dump_dir` (default
  `{datadir}/fastsync/`) — bitcoind writes the snapshot there, Fulcrum
  reads it back. Both containers must mount this path with read-write
  access at the same absolute path.
- **RPC auth** to bitcoind (`bitcoind = host:port` + `rpcuser` / `rpcpassword`
  or `rpccookie`).

### Strict mode

- Only `bitcoind` + RPC auth. No `dumptxoutset`, no shared dir. Slower
  (full sequential replay from genesis) but dependency-free.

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

# Progressive mode (default — this line is optional)
progressive_boot_mode = progressive

# Auto-dump (Fulcrum drives dumptxoutset itself, default true)
fastsync_auto_dump = true
fastsync_dump_dir = /shared         # must be RW in both containers
fastsync_dump_timeout_secs = 7200   # generous for mainnet

# Operator-facing monitoring (HTTP JSON; always available, no bind-gate)
stats = 127.0.0.1:8080

# Progress log cadence: one line per N blocks for [A-BlockCapture],
# [B-TxhashIndex], [C-HistoryIndexBuild], [C-TipCatchup]. 0 disables.
log_progress_interval = 1000
```

For strict mode, omit all `fastsync_*` keys and set:

```conf
progressive_boot_mode = strict
```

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
after `PHASE_C_READY`. Fulcrum now defers the dump until the first
`upToDate` signal — if you don't see the `Dump:` log line yet, Phase C
hasn't completed. Check `/progress`.

---

## 7. What changed from earlier versions

If you're migrating from a pre-binary-option Fulcrum:

- `progressive_boot_mode = progressive-fast` was **renamed** to
  `progressive`. The old `progressive` (sequential-replay Phase C) is
  gone — the new `progressive` IS the snapshot-fast-sync pipeline.
- `progressive_boot_mode = dual` was **removed**. No replacement.
- Default changed from `strict` to `progressive`.
- RPC port no longer accepts connections pre-`PHASE_C_READY`. Early
  serving (with `METHOD_NOT_READY` errors) was removed.
- Crash recovery is automatic (one retry); the previous "wipe the datadir
  and restart" operator instruction is no longer the first line of
  defense.

Config files using the removed values will throw a targeted `BadArgs`
error with migration guidance on startup.
