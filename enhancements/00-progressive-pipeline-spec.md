# Progressive Multi-Phase Indexing Spec (V2)

Status: Draft for alignment
Branch: feature/progressive-pipeline-spec-v2
Audience: Fulcrum maintainers and operators

## 1. Problem Statement

Fresh-node initial indexing can take many days before Fulcrum is fully usable by wallets and index consumers. The current behavior is effectively all-or-nothing: complete most expensive indexing work before full feature readiness.

We want a phased pipeline that:
- makes the node useful earlier,
- persists progress safely,
- keeps correctness explicit,
- and converges automatically to full Electrum compatibility.

## 2. Goals

1. Provide one simple operator switch for startup behavior.
2. On a clean data dir, run phases automatically in order without operator intervention.
3. Persist phase outputs durably so restart never discards completed work.
4. Expose clear readiness semantics so clients know what is available.
5. Reach FULL_READY with no manual migration steps.

## 3. Non-Goals

1. No claim that full indexing wall-clock will always be dramatically shorter in V2.
2. No silent behavior that returns partial data as if complete.
3. No forced protocol break for existing strict-mode users.

## 4. Operator UX

Introduce one config key:
- `progressive_boot_mode = progressive | strict | dual`

Behavior:
- `progressive`: phased serving with explicit readiness gating.
- `strict`: legacy semantics; serve only when full correctness is available.
- `dual`: expose strict and progressive endpoints simultaneously for testing/migration.

Expected operator flow (fresh boot):
1. Set `progressive_boot_mode=progressive`.
2. Start Fulcrum against empty data dir.
3. Fulcrum executes Phase A -> B -> C -> D automatically.
4. If restarted, Fulcrum resumes from latest committed phase checkpoint.
5. When Phase C completes, state becomes FULL_READY.

Advanced tuning keys (optional, not required for default UX):
1. `worker_threads` (+ `worker_threads_reserve_pct`, `worker_threads_min`, `worker_threads_max`) for CPU-side processing parallelism.
2. `bitcoind_clients` for RPC fetch concurrency to bitcoind.
3. `phase_a_shards` for Phase A shard-file parallelism (`0` = auto).
4. `phase_a_inflight` for maximum in-flight async Phase A shard-write jobs.

## 5. Phase Model

## Phase A: Canonical Block Capture

Purpose:
- Fast sequential ingestion of immutable chain material.

Writes:
- canonical block metadata,
- tx metadata needed for replay,
- append-only block/tx journal segments,
- durable checkpoints.

Skips:
- expensive full history merges,
- complete spend-state materialization.

Exit condition:
- all blocks up to chain tip captured and checkpointed.


### 5.1 Phase A Throughput Architecture (I/O + Memory Optimized)

Phase A is explicitly designed as a streaming pipeline to maximize device throughput and minimize small random writes.

Pipeline stages:
1. `Fetch`: request upcoming block payloads from bitcoind with bounded in-flight concurrency.
2. `Decode`: parse and normalize block/tx records in memory arenas.
3. `Pack`: append normalized records into large contiguous segment buffers.
4. `Flush`: single-writer sequential segment writes + periodic manifest checkpointing.

Key design rules:
1. Never write per-record/per-tx to disk in Phase A. Write only packed segment chunks.
2. Prefer one sequential writer path per segment device to avoid head-of-line seek amplification.
3. Keep fetch and flush overlapped so writing prior chunks does not stall ingest of next blocks.
4. Use bounded queues between stages to prevent unbounded memory growth.

Memory model:
1. Reserve fixed pool budgets per stage (`fetch_pool`, `decode_pool`, `pack_pool`).
2. Use reusable arenas/slabs to avoid allocator churn for each block.
3. Use a hard global watermark; when exceeded, throttle fetch before OOM pressure.

Write model:
1. Group commit by size and time, whichever comes first (example target: 32-128 MiB chunks or 250-500 ms cadence).
2. Append-only segment format with CRC per frame and segment trailer checksum.
3. Fsync manifest/checkpoint less frequently than data frames (amortized durability), but always at phase checkpoints.
4. Prefer large contiguous writes (`writev`/buffered batched appends) over many small writes.

Disk-aware flow control:
1. Track moving averages for flush latency, queue depth, and dirty bytes.
2. Reduce fetch concurrency when flush latency rises above threshold.
3. Increase fetch concurrency only when write queue drains and decode workers are underutilized.
4. Keep controller hysteresis to avoid oscillation.

RPC overlap strategy:
1. Keep multiple block downloads in flight while writer is flushing previous pack buffers.
2. Separate RPC timeout/backoff policy from local disk backpressure policy.
3. Continue to prefetch headers/hash ranges even when block payload fetch is temporarily throttled.

Crash/restart durability:
1. Commit checkpoints only on durable segment boundaries.
2. On restart, validate last segment trailer and truncate to last good frame.
3. Resume fetch from last committed height, not last observed in-memory height.

Outcome target:
- Phase A should be bounded primarily by sustained sequential write bandwidth and decode CPU, not by random metadata I/O.

Current implementation status (2026-04-21):
1. Phase A sharded capture is active and writes to `datadir/phase_a_segments/segment-shard-*.paseg`.
2. Shard count auto-derives from effective `worker_threads` (capped at 16) unless `phase_a_shards` is explicitly configured.
3. In-flight write depth is explicitly tunable via `phase_a_inflight` (default `256`), enforced by a semaphore.
4. Startup logs now report shard-mode (`auto` vs `configured`) with effective shard/worker/inflight values.

## Phase B: Confirmed History Construction

Purpose:
- Build script-hash confirmed history index from Phase A artifacts.

Writes:
- batched/sorted history index tables,
- phase progress manifests.

Exit condition:
- full confirmed-history coverage for captured height range.


### 5.2 Phase B Throughput Architecture (History Build at Scale)

Phase B is expected to be the dominant wall-clock phase on most mainnet hosts.
Reason: building confirmed history (`hashX -> tx entries`) has very high key cardinality and can create severe write amplification if processed as small random merges.

Design objective:
- Keep Phase B bounded by large sequential read/write throughput and merge CPU, not by random point updates and compaction storms.

Input path:
1. Read Phase A segment files sequentially with readahead.
2. Decode into compact history tuples (`hashX`, `height`, `tx_num`, `flags`) using reusable memory arenas.
3. Avoid touching RocksDB per tuple.

Partitioning model:
1. Deterministically shard by `hashX` prefix (for example 256 logical shards grouped into `N` worker shards).
2. Each shard has independent in-memory buffers and spill files.
3. Keep shard ownership stable during a run to maximize cache locality.

External-sort style build:
1. Accumulate large per-shard batches in memory.
2. Sort tuples by final key order in-memory.
3. Spill sorted runs to disk as large append-only run files when memory threshold is reached.
4. Perform k-way merge of runs into final sorted streams.
5. Bulk-ingest merged streams into history tables in large batches.

Write path rules:
1. No per-item DB merges in hot path.
2. Prefer `WriteBatch`/bulk ingestion windows with large payloads.
3. Keep WAL/sync cadence amortized and checkpoint-oriented, not per-block.
4. Explicitly cap flush frequency to reduce tiny fsync bursts.

Compaction control:
1. Tune for ingest profile (larger memtables, fewer level-0 stalls, larger compaction readahead).
2. Throttle ingest when compaction debt or stall counters exceed thresholds.
3. Prioritize smooth sustained throughput over short spikes that trigger long stalls.

Resource scheduling:
1. Separate worker pools:
   - parse workers,
   - sort workers,
   - merge workers,
   - DB ingest workers (small count).
2. Use bounded queues between pools with backpressure.
3. Keep one global memory governor across all shard buffers and merge heaps.

Adaptive controller:
1. Monitor:
   - segment read throughput,
   - spill/merge throughput,
   - DB write throughput,
   - compaction pending bytes,
   - stall time.
2. Decrease ingest parallelism when compaction/stall pressure rises.
3. Increase shard merge parallelism only when DB is not backlog-bound.

Durability and restart:
1. Persist per-shard phase markers (`input_height`, `spill_run_id`, `merged_run_id`, `db_commit_seq`).
2. Recovery resumes from last committed shard marker, not from phase start.
3. Use idempotent merge/ingest boundaries so replay is safe after crash.

Readiness transition criteria (`PHASE_B_READY`):
1. All shard streams merged and ingested up to Phase A tip checkpoint.
2. History coverage manifest finalized with checksum.
3. Spot-check validator confirms sampled `hashX` history equivalence against strict path.

Operator-facing tuning knobs (initial):
1. `progressive_b_shards` (logical shard count)
2. `progressive_b_mem_budget_mb` (total Phase B memory budget)
3. `progressive_b_spill_run_target_mb` (spill file target size)
4. `progressive_b_merge_fanin` (k-way merge fan-in)
5. `progressive_b_db_batch_mb` (bulk DB write batch target)
6. `progressive_b_compaction_throttle` (adaptive throttle aggressiveness)

Success target:
- Phase B should scale with available CPU cores and disk sequential bandwidth without entering prolonged compaction stalls.

## Phase C: Spend-State and Balance Layer

Purpose:
- Construct UTXO/spend-state dependent indexes for full wallet-correct responses.

Writes:
- spend-state/UTXO derived tables,
- consistency markers.

Exit condition:
- all methods requiring spend-state satisfy strict correctness.


### 5.3 Phase C Architecture (Spend-State and Wallet-Correctness)

Phase C is correctness-critical: this is the first phase that must satisfy strict wallet semantics for balance, UTXO, and spendability-aware calls.

Default scheduling:
1. Run sequentially after Phase B (`A -> B -> C`).
2. Do not overlap with Phase B by default.
3. Optional overlap mode (`B || C`) is advanced-only and must enforce hard resource partitioning.

Primary objective:
- Build spend-state indexes deterministically with restart-safe checkpoints, while keeping throughput high enough to avoid multi-day tail stall.

Input sources:
1. Phase A canonical segments (immutable transaction/connectivity material).
2. Phase B history outputs and coverage metadata (for cross-checks and consistency assertions).
3. Chain-tip and reorg boundary metadata from manifest/checkpoint state.

Computation model:
1. Reconstruct spend graph transitions in deterministic height order.
2. Resolve outpoint creation/spend status using compact lookup structures keyed by txo identifier.
3. Emit wallet-facing aggregates (confirmed/unconfirmed balances, UTXO sets, spend flags) as derived artifacts.

Write strategy:
1. Batch spend-state updates in large write windows; no per-event sync writes.
2. Separate hot mutable state from append-only audit/proof metadata where possible.
3. Commit checkpoints by height windows (for example every N blocks or M MiB of state delta).
4. Use idempotent batch boundaries so replay after crash cannot double-apply spends.

Correctness invariants:
1. A UTXO cannot be simultaneously marked unspent and spent at same chain height view.
2. Reorg rollback must restore prior spend-state exactly for rolled-back range.
3. `get_balance` must equal fold(`listunspent`) under same token filter and height view.
4. `utxo.get_info` must be derivable from canonical tx + spend-state tables without ambiguity.

Reorg handling:
1. Maintain reversible delta logs per checkpoint window for bounded rewind.
2. On reorg, rewind to last safe checkpoint below fork point, then replay forward.
3. If rollback window exceeds retained deltas, rebuild from nearest durable phase boundary.

Resource model:
1. Dedicated memory budget for spend lookup caches and batch write buffers.
2. Bounded worker pools for:
   - spend resolution,
   - aggregate materialization,
   - DB write/flush.
3. Adaptive controller throttles compute workers when write stalls or compaction debt rises.

Optional overlap mode (`B || C`) requirements:
1. Disabled by default.
2. Must enforce explicit caps (CPU%, memory MB, write bandwidth quota) per phase.
3. Must prioritize Phase B completion path if shared-storage stall pressure appears.
4. Must expose per-phase stall metrics so operators can disable overlap safely.

Durability and restart:
1. Persist Phase C markers: `c_input_height`, `c_checkpoint_height`, `c_commit_seq`, `c_reorg_epoch`.
2. Startup validates last committed marker and replays only uncommitted tail.
3. Any partial batch without commit marker is discarded and reprocessed deterministically.

`PHASE_C_READY` transition criteria:
1. Spend-state built to at least Phase B-ready tip boundary.
2. Invariant checks pass on sampled and rolling windows.
3. Wallet API parity checks pass against strict reference path.
4. Readiness flips atomically to `PHASE_C_READY` (`FULL_READY`).

Operator-facing tuning knobs (initial):
1. `progressive_c_mem_budget_mb`
2. `progressive_c_batch_blocks`
3. `progressive_c_write_batch_mb`
4. `progressive_c_spend_cache_entries`
5. `progressive_c_reorg_delta_window_blocks`
6. `progressive_c_overlap_enable` (default: false)
7. `progressive_c_overlap_cpu_pct` / `progressive_c_overlap_mem_mb`

Success target:
- Reach `FULL_READY` with strict correctness guarantees and predictable restart/reorg behavior, while avoiding write-stall collapse.


### 5.4 Starter Defaults by Hardware Class

These are initial operator defaults for first implementation and benchmarking.
They are intentionally conservative for stability and should be auto-tuned later by observed throughput and stall metrics.

Hardware classes:
1. `low`: 4 CPU cores, 8-16 GiB RAM, SATA SSD.
2. `medium`: 8 CPU cores, 16-32 GiB RAM, entry NVMe.
3. `high`: 16+ CPU cores, 32+ GiB RAM, fast NVMe.

Phase B starter defaults:

| Variable | low | medium | high |
|---|---:|---:|---:|
| `progressive_b_shards` | 64 | 128 | 256 |
| `progressive_b_mem_budget_mb` | 2048 | 6144 | 12288 |
| `progressive_b_spill_run_target_mb` | 64 | 128 | 256 |
| `progressive_b_merge_fanin` | 8 | 16 | 24 |
| `progressive_b_db_batch_mb` | 16 | 32 | 64 |
| `progressive_b_compaction_throttle` | 7 | 5 | 3 |

Notes for `progressive_b_compaction_throttle`:
1. Lower value means less throttling (higher risk of compaction spikes).
2. Higher value means stronger throttling (lower risk, lower peak ingest).

Phase C starter defaults:

| Variable | low | medium | high |
|---|---:|---:|---:|
| `progressive_c_mem_budget_mb` | 1536 | 4096 | 8192 |
| `progressive_c_batch_blocks` | 500 | 1000 | 2000 |
| `progressive_c_write_batch_mb` | 8 | 16 | 32 |
| `progressive_c_spend_cache_entries` | 250000 | 1000000 | 3000000 |
| `progressive_c_reorg_delta_window_blocks` | 288 | 720 | 2016 |
| `progressive_c_overlap_enable` | false | false | false |
| `progressive_c_overlap_cpu_pct` | 15 | 25 | 35 |
| `progressive_c_overlap_mem_mb` | 512 | 1536 | 3072 |

Notes for overlap defaults:
1. Overlap remains disabled by default in all classes for first release.
2. If enabled, start with these caps and increase only when Phase B throughput remains stable.

Validation guidance:
1. Treat these as starting points, not universal optima.
2. Keep `PHASE_B_READY` time and compaction stall time as the first tuning targets.
3. Never trade away Phase C correctness invariants for throughput gains.


### 5.5 First Benchmark Protocol (Standardized)

Use this protocol for the first tuning rounds so results are comparable across machines and branches.

Test prerequisites:
1. Same Bitcoin Core source chain data and same chain height snapshot for all runs.
2. Fresh empty Fulcrum data directory per run (`fulcrum-baseline`, `fulcrum-test-1`, etc).
3. Fixed host workload during run (no unrelated heavy jobs).
4. Fixed Docker resource limits (or explicitly recorded if unlimited).

Run matrix (minimum):
1. Baseline image + defaults (`progressive_boot_mode=progressive`, class defaults).
2. Candidate image + same defaults.
3. Candidate image + tuned profile (single-variable or small grouped changes).
4. Repeat each run at least 3 times.

Execution procedure per run:
1. Stop Fulcrum cleanly and confirm container exited.
2. Point to fresh empty Fulcrum dir.
3. Start Fulcrum with target profile.
4. Capture logs and metrics from process start until at least `PHASE_B_READY`; continue to `FULL_READY` when feasible.
5. Archive run artifacts with timestamp and profile identifier.

Required captured metrics:
1. `time_to_phase_a_ready_seconds`
2. `time_to_phase_b_ready_seconds`
3. `time_to_full_ready_seconds`
4. mean/median p95 ingest throughput per phase
5. compaction stall time and pending-bytes peaks
6. write throughput and read throughput by phase
7. restart recovery time from forced restart during each phase

Stability checks:
1. No invariant failures in Phase C checks.
2. No unbounded memory growth beyond configured budgets.
3. No repeated long stall loops (>60s) without forward progress.
4. No readiness regression after restart (state monotonicity preserved).

Comparison method:
1. Compare medians across repeated runs, not single-best samples.
2. Report uplift for:
   - time to `PHASE_A_READY`,
   - time to `PHASE_B_READY`,
   - time to `FULL_READY`.
3. Reject tuning that improves one phase but causes unacceptable regressions in others or violates correctness/stability checks.

Release gate for default changes:
1. Candidate defaults must improve median `PHASE_B_READY` and/or `FULL_READY` on at least two hardware classes.
2. Candidate defaults must not worsen correctness, restart recovery behavior, or compaction stability.


### 5.6 Phase D Architecture (Steady-State Optimization and Maintenance)

Phase D starts after `PHASE_C_READY` and runs continuously as a background stewardship layer.
It must improve long-term performance and storage health without compromising live query latency or correctness.

Primary objectives:
1. Keep storage layout healthy (compaction debt controlled, fragmented state reduced).
2. Improve hot-path query latency via adaptive cache warming.
3. Reclaim temporary/obsolete artifacts safely.
4. Provide bounded, restart-safe maintenance work with clear operator controls.

Core Phase D task classes:
1. `Compaction Steward`: schedule compactions with latency-aware pacing.
2. `Cache Steward`: maintain hot sets for headers, recent history, and spend-state lookups.
3. `Retention Steward`: prune temporary artifacts from Phase A/B/C after safety criteria are met.
4. `Integrity Steward`: run rolling consistency/sanity scans and record anomalies.
5. `Telemetry Steward`: compute and publish long-window maintenance metrics.

Scheduling model:
1. Cooperative scheduler with task priorities and fixed per-cycle budgets.
2. Query-protection first: when foreground latency rises, D tasks back off automatically.
3. Burst limits per task type to avoid long monopolization of I/O channels.
4. Support maintenance windows for aggressive housekeeping when configured.

Resource governance:
1. Hard caps for Phase D CPU, memory, and write bandwidth.
2. Token-bucket I/O governor for background writes.
3. Distinct queue depths per task class with drop/defer policy for non-critical tasks.
4. Dynamic de-prioritization when compaction stalls or RPC tail latency crosses threshold.

Compaction policy (steady-state):
1. Prefer incremental compaction over infrequent heavy compaction spikes.
2. Avoid compaction overlap with high-traffic windows unless debt is critical.
3. Track and bound compaction debt (pending bytes, stall ratio, L0 pressure).
4. Escalate to maintenance-window mode only when debt exceeds critical threshold.

Cache warming policy:
1. Build hot sets from actual request traces (recency + frequency).
2. Warm in bounded batches; do not evict high-value live-cache entries aggressively.
3. Separate immutable hot data warming (headers/history metadata) from mutable state warming.
4. Recompute hot-set candidates periodically with hysteresis to avoid churn.

Retention and cleanup policy:
1. Define minimum retention windows per artifact class:
   - Phase A journal segments,
   - Phase B spill/merge scratch files,
   - rollback delta logs,
   - temporary benchmark traces.
2. Cleanup only after corresponding phase-complete and recovery-safety markers are durable.
3. Perform delete/prune in bounded batches to avoid filesystem shock.
4. Keep optional safety snapshots when retention policy is in conservative mode.

Integrity checks:
1. Rolling sampled cross-checks between wallet APIs and underlying tables.
2. Rolling sampled verification of historical index continuity.
3. Marker/manifest sanity checks at startup and periodic runtime intervals.
4. Escalation path: warn -> degrade maintenance intensity -> request operator action on severe mismatch.

Durability and restart:
1. Persist per-task cursors/checkpoints so long scans resume, not restart.
2. Persist cleanup journal (`planned`, `in-progress`, `committed`) for crash-safe pruning.
3. On restart, replay unfinished maintenance actions idempotently.
4. Never let Phase D actions invalidate Phase A/B/C recovery guarantees.

Operator-facing knobs (initial):
1. `progressive_d_enable` (default: true)
2. `progressive_d_cpu_pct`
3. `progressive_d_mem_budget_mb`
4. `progressive_d_io_write_mb_s`
5. `progressive_d_compaction_mode` (`incremental`, `balanced`, `aggressive`)
6. `progressive_d_cache_warm_enable`
7. `progressive_d_cleanup_enable`
8. `progressive_d_integrity_scan_enable`
9. `progressive_d_maintenance_window` (cron-like window spec)
10. `progressive_d_retention_profile` (`conservative`, `balanced`, `lean`)

Observability requirements for Phase D:
1. task backlog depth by class.
2. CPU/memory/I/O usage vs configured caps.
3. compaction debt trend and stall ratio.
4. cache warm hit-rate uplift estimates.
5. cleanup reclaimed bytes and artifact counts.
6. integrity check pass/fail counts.

Success criteria:
1. Foreground query latency remains within target while D is active.
2. Compaction debt remains bounded over long-running operation.
3. Storage footprint growth is controlled by retention policy.
4. Restart after crash resumes maintenance safely with no data integrity regressions.


### 5.7 Phase D Starter Defaults by Hardware Class

These defaults prioritize foreground query protection first, then maintenance throughput.

| Variable | low | medium | high |
|---|---:|---:|---:|
| `progressive_d_enable` | true | true | true |
| `progressive_d_cpu_pct` | 10 | 15 | 20 |
| `progressive_d_mem_budget_mb` | 512 | 1024 | 2048 |
| `progressive_d_io_write_mb_s` | 8 | 20 | 40 |
| `progressive_d_compaction_mode` | incremental | balanced | balanced |
| `progressive_d_cache_warm_enable` | true | true | true |
| `progressive_d_cleanup_enable` | true | true | true |
| `progressive_d_integrity_scan_enable` | true | true | true |
| `progressive_d_maintenance_window` | (unset) | (unset) | (unset) |
| `progressive_d_retention_profile` | conservative | balanced | balanced |

Notes:
1. Keep maintenance window unset initially; enable only when 24/7 query traffic allows a low-traffic window.
2. If foreground p95 latency rises, reduce `progressive_d_cpu_pct` and `progressive_d_io_write_mb_s` before disabling D completely.
3. Use `aggressive` compaction mode only during controlled maintenance windows.
4. Prefer `conservative` retention on early deployments until recovery behavior has been validated in production-like restarts.

## Phase D: Optimization and Stewardship

Purpose:
- Continuous stewardship after FULL_READY (see Section 5.6).

Exit condition:
- continuous; not required for FULL_READY.

## 6. Readiness Contract

Expose explicit readiness state machine:
- `BOOTSTRAP`
- `PHASE_A_READY`
- `PHASE_B_READY`
- `PHASE_C_READY` (alias `FULL_READY`)

In `progressive` mode:
- methods requiring unavailable layers return deterministic errors:
  - `INDEX_NOT_READY`
  - `METHOD_NOT_READY`
  - `RANGE_NOT_READY`
- error payload includes:
  - current readiness,
  - required readiness,
  - optional ETA hint if known.

In `strict` mode:
- server denies standard query serving until `FULL_READY`.

In `dual` mode:
- strict port enforces strict semantics,
- progressive port exposes staged semantics.


### 6.1 Electrum Method Readiness Matrix (Initial Contract)

This matrix defines the required readiness on the progressive endpoint. If a method is called before the required readiness, Fulcrum must return `METHOD_NOT_READY` with `current_readiness`, `required_readiness`, and `method`.

| Method family | Required readiness | Before ready |
|---|---|---|
| `server.version`, `server.ping`, `server.features`, `server.banner`, `server.donation_address`, `server.peers.subscribe` | `BOOTSTRAP` | Always available. |
| `blockchain.headers.get_tip`, `blockchain.headers.subscribe`, `blockchain.headers.unsubscribe`, `blockchain.block.header`, `blockchain.block.headers`, `blockchain.header.get` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `blockchain.relayfee`, `blockchain.estimatefee` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `blockchain.transaction.get`, `blockchain.transaction.get_height`, `blockchain.transaction.get_confirmed_blockhash`, `blockchain.transaction.get_merkle`, `blockchain.transaction.id_from_pos` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `blockchain.transaction.broadcast`, `blockchain.transaction.broadcast_package` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `mempool.get_fee_histogram`, `mempool.get_info` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `blockchain.scripthash.get_history`, `blockchain.scripthash.get_status`, `blockchain.scripthash.subscribe`, `blockchain.scripthash.unsubscribe` | `PHASE_B_READY` | `METHOD_NOT_READY` |
| `blockchain.address.get_history`, `blockchain.address.get_status`, `blockchain.address.subscribe`, `blockchain.address.unsubscribe`, `blockchain.address.get_first_use`, `blockchain.scripthash.get_first_use` | `PHASE_B_READY` | `METHOD_NOT_READY` |
| `blockchain.scripthash.get_mempool`, `blockchain.address.get_mempool` | `PHASE_B_READY` | `METHOD_NOT_READY` |
| `blockchain.scripthash.get_balance`, `blockchain.scripthash.listunspent` | `PHASE_C_READY` | `METHOD_NOT_READY` |
| `blockchain.address.get_balance`, `blockchain.address.listunspent` | `PHASE_C_READY` | `METHOD_NOT_READY` |
| `blockchain.utxo.get_info` | `PHASE_C_READY` | `METHOD_NOT_READY` |
| `blockchain.transaction.dsproof.*` | `PHASE_A_READY` | `METHOD_NOT_READY` |
| `blockchain.rpa.*`, `blockchain.reusable.*` | `PHASE_C_READY` | `METHOD_NOT_READY` |

Notes:
1. `PHASE_C_READY` is the first readiness that guarantees strict wallet correctness for balance and UTXO semantics.
2. `PHASE_B_READY` intentionally enables history/status flows before spend-state completion.
3. Any method depending on a partial height range must return `RANGE_NOT_READY` when the query crosses the indexed boundary.

### 6.2 Readiness API Contract

Status output MUST include:
1. `readiness`: `BOOTSTRAP | PHASE_A_READY | PHASE_B_READY | PHASE_C_READY`
2. `phase`: `A | B | C | D`
3. `phase_tip_height`: last committed height for active phase
4. `fully_indexed_height`: highest height satisfying `FULL_READY` semantics
5. `required_readiness_by_method`: compact map for clients that want to preflight calls

Error payload for pre-ready call:
```json
{
  "code": "METHOD_NOT_READY",
  "message": "Method requires PHASE_C_READY",
  "data": {
    "method": "blockchain.scripthash.get_balance",
    "current_readiness": "PHASE_B_READY",
    "required_readiness": "PHASE_C_READY"
  }
}
```


### 6.3 Client Compatibility and Wallet Behavior

Progressive mode must be predictable for existing Electrum clients and integrators.

Compatibility guarantees:
1. Handshake/protocol framing stays Electrum-compatible; no wire-format break.
2. Methods that are not ready fail explicitly with deterministic codes, never silent partial success.
3. `strict` endpoint behavior remains equivalent to legacy Fulcrum semantics.

Client guidance:
1. Treat `METHOD_NOT_READY` and `RANGE_NOT_READY` as retryable readiness conditions, not fatal node errors.
2. Back off with jitter (for example 5-30 seconds) before retrying deferred methods.
3. Use readiness/status info to gate UI features (history first, balances later).
4. For subscriptions requested before readiness, clients should retry after readiness transition events.

Dual-mode migration guidance:
1. Wallets requiring full correctness can stay on strict endpoint immediately.
2. Explorers/indexers can use progressive endpoint for earlier partial utility.
3. Operators can migrate clients incrementally without changing backend data layout.

Support policy:
1. Any readiness reclassification of an RPC method requires release-note callout.
2. Error code meanings are stable once released.

## 7. API Surface and Compatibility

1. Add status method or extend existing status output with:
   - readiness state,
   - phase progress counters,
   - checkpoint height per phase.
2. Keep protocol framing backward-compatible.
3. New error codes are additive and namespaced.

## 8. Data Model and Persistence

Required durable artifacts:
1. `phase_manifest.json`
   - current phase,
   - completed phase boundaries,
   - checkpoint heights,
   - schema version.
2. append-only segment set (Phase A outputs).
3. per-phase completion markers with checksums/CRC.

Rules:
- never mark a phase complete before fsync-safe manifest update,
- startup recovery validates markers before resuming,
- recovery falls back to last known-good checkpoint.

## 9. Scheduler and Auto-Transition

1. Single orchestrator owns phase transitions.
2. Transitions are monotonic: A -> B -> C -> D.
3. Transition requirements are validated atomically.
4. Restart resumes current phase from checkpoint.
5. Reorg handling:
   - if reorg depth is within retained boundary data, rewind affected phase cursors,
   - otherwise trigger bounded replay from last safe checkpoint.

## 10. Performance Strategy

Time-to-usable improvement is primary KPI, not only total completion time.

Expectation:
- On most hosts, Phase B is the primary wall-clock bottleneck; Phase C is the primary strict-correctness bottleneck.

Primary KPIs:
1. time to `PHASE_A_READY` (fresh boot).
2. time to `PHASE_B_READY`.
3. time to `FULL_READY`.
4. method-level readiness latency for high-value calls.

Secondary KPIs:
1. sustained tx/s while in each phase,
2. write amplification and compaction pressure,
3. restart recovery time.

## 11. Observability

Structured log events for:
1. phase start/complete,
2. checkpoint flushes,
3. transition decisions,
4. readiness changes,
5. recovery and rewind events,
6. per-phase throughput snapshots.
7. effective startup concurrency selections (worker threads, bitcoind RPC clients, Phase A shard count, Phase A inflight window).

Metrics (counters/gauges):
1. `progressive_phase{phase}`
2. `progressive_checkpoint_height{phase}`
3. `progressive_time_to_ready_seconds{state}`
4. `progressive_requests_deferred_total{method,reason}`

## 12. Safety and Correctness Guardrails

1. Never serve full-correctness methods before required phase.
2. Never return partial data with full-success code.
3. Phase completion markers require checksum validation.
4. Dual-mode strict endpoint must always remain strict.

## 13. Rollout Plan

## Milestone 1: Contract and Plumbing
- implement `progressive_boot_mode` parsing,
- readiness state surface,
- strict/progressive request gating,
- status endpoint readiness reporting.

## Milestone 2: Robust Phase A
- finalize append-only capture pipeline,
- durable manifests and restart safety,
- verify `PHASE_A_READY` transition correctness.

## Milestone 3: Deterministic Phase B/C
- implement auto-transitions,
- deterministic deferred-history build,
- spend-state completion and `FULL_READY` flip.

## Milestone 4: Dual Mode and Hardening
- strict + progressive ports,
- long-run recovery tests,
- reorg and crash fault injection.

## Milestone 5: Phase D Production Hardening
- implement Phase D scheduler, resource caps, and task-class backpressure,
- add retention/cleanup journal with crash-safe replay,
- validate long-run latency protection under maintenance load.

## 14. Acceptance Criteria

1. Fresh boot with `progressive` reaches `PHASE_A_READY` significantly earlier than legacy FULL_READY.
2. Restart at any point resumes without losing completed phase work.
3. `strict` behavior remains backward-compatible.
4. `dual` mode exposes both semantics concurrently without data divergence.
5. On completion, `FULL_READY` query results match strict baseline.
6. Phase D keeps maintenance work within configured resource caps while preserving foreground latency targets.

## 15. Open Decisions (Need Team Agreement)

1. Whether any method should have a best-effort mode before its required readiness.
2. Whether progressive mode should be default in future releases.
3. Whether dual mode uses separate ports or logical namespaces.
4. Minimum retained segment history for safe rewind handling.
5. Whether any wallet-facing method should be downgraded to PHASE_A for aggressive fast-start profiles.

## 16. Initial Recommendation

1. Implement `progressive` first.
2. Keep `strict` default for first release.
3. Add `dual` once progressive correctness and telemetry are proven.
4. Publish an operator guide with explicit readiness expectations.

## 17. Implementation Checklist (Execution Order)

This checklist is the build order for the first production implementation.

### A. Lock Goals and Gates

- [ ] Define numeric SLOs for:
  - `time_to_phase_a_ready_seconds <= 21600` (6h)
  - `time_to_first_wallet_usable_seconds <= 43200` (12h, `PHASE_B_PARTIAL`)
  - `time_to_phase_b_ready_seconds <= 259200` (72h)
  - `time_to_full_ready_seconds <= 604800` (7d)
- [ ] Define regression budgets:
  - p95 query latency under Phase D defaults: `<= +10%` vs strict baseline
  - memory over configured phase budget: `<= +5%`
  - compaction stall time share: `<= 15%` during B and `<= 8%` during C/D
  - restart recovery from crash (any phase): `<= 600s` (10 min)
- [ ] Define ship blockers (must-pass conditions):
  - any Phase C correctness invariant failure
  - readiness monotonicity break after restart
  - `PHASE_A_READY` slower than strict baseline by more than `10%`
  - foreground latency regression under Phase D defaults greater than `10%`
  - any restart where `PHASE_B_READY` is reached but startup emits `PeerMgr cannot be started until we have a valid genesis hash`
  - any restart where progressive path emits `txnum2txhash ... out of range` lookups for normal startup flow
  - uncontrolled readiness-loop log spam (for example repeating identical “Phase A capture already at tip ...” every few seconds without state change)

### B. Readiness Contract Finalization

- [ ] Add explicit `PHASE_B_PARTIAL` readiness state for earliest wallet usability.
- [ ] Define exact indexed-range semantics for partial history responses.
- [ ] Finalize method-by-method readiness matrix including partial-range behavior.
- [ ] Freeze error code contract (`METHOD_NOT_READY`, `RANGE_NOT_READY`, payload schema).

### C. Persistent Schema and Recovery

- [x] Freeze `phase_manifest` schema and versioning strategy.
  - [x] initial v1 manifest persisted at `datadir/phase_manifest.json`
  - [x] fields: `schema_version`, `phase`, `state`, `phase_a_checkpoint_height`, `phase_a_ready`, `storage_tip_height`, `updated_at_utc`
- [x] Freeze Phase A segment/frame schema and checksum model.
  - [x] frame header: `magic/version/size/crc`
  - [x] payload includes block identity/header + coarse counters + tx hash list
  - [x] append path now supports segment rollover (`segment-000001.paseg`, `segment-000002.paseg`, ...)
- [ ] Freeze per-phase checkpoint marker schemas (A/B/C/D).
- [x] Add persistent readiness markers in Meta DB for:
  - `PHASE_A_READY`
  - `PHASE_B_READY`
- [ ] Implement forward/backward compatibility checks for manifest/schema upgrades.

### D. Phase Orchestrator

- [ ] Implement central orchestrator for monotonic transitions `A -> B -> C -> D`.
- [ ] Implement restart resume logic from durable checkpoints.
  - [x] Phase A startup now replays all durable segment artifacts (`segment-*.paseg` and `segment-shard-*.paseg`),
    truncates partial/corrupt tails, and reconciles `phase_a_checkpoint_height` before block download resumes.
  - [ ] Phase B/C restart cursors and rewind semantics are still pending.
- [ ] Implement reorg rewind/replay hooks across phase cursors.
- [ ] Add transition audit logs and state-change metrics.

### E. Phase A Implementation (Fast Capture)

- [x] Implement `Fetch -> Decode -> Pack -> Flush` pipeline with bounded queues (Phase A progressive path).
  - [x] `Fetch`: downloader emits validated raw blocks via `putPhaseABlock` when progressive mode is active (and RPA indexing is not enabled).
  - [x] `Decode + Pack`: Phase A worker threads now deserialize fetched raw blocks and build frame payloads off the downloader hot path.
  - [x] `Flush`: existing shard writers continue append+flush cadence with bounded in-flight queue pressure.
  - [x] tuning surface added for hardware classes (`phase_a_*` queue/memory/adaptive knobs) and exported via options map.
- [x] Add append-only frame capture path in Controller:
  - records are appended to `datadir/phase_a_segments/segment-*.paseg`
  - each frame has magic/version/size/crc + payload
  - payload currently includes height/hash/header + coarse block counters + tx hash list
- [x] Enable progressive Phase A fast path:
  - in `progressive` mode before `PHASE_A_READY`, block processing uses append-only capture (skips strict `storage->addBlock` path)
  - download base can resume from manifest checkpoint (`phase_a_checkpoint_height`) to avoid reprocessing loops
- [x] Tie Phase A shard parallelism to worker-thread sizing and expose override.
  - [x] `phase_a_shards=0` (default) now auto-selects shard count from effective `worker_threads` (capped)
  - [x] `phase_a_shards>0` pins shard count explicitly
  - [x] startup capture log reports `shards`, mode (`auto|configured`), and `worker_threads`
- [x] Expose Phase A in-flight write depth as a tunable config (`phase_a_inflight`).
  - [x] default remains `256` for parity with prior behavior
  - [x] startup capture log reports effective `inflight` and source (`default|configured`)
- [x] Implement fixed memory pools and global watermark backpressure.
  - [x] add adaptive backlog throttling for progressive Phase A based on:
    - segment flush pressure (`flush()` latency tiers)
    - approximate in-memory backlog bytes (`dlResultsApproxBytes`)
  - [x] expose queue pressure in stats (`BackLog.approxQueuedBytes`)
  - [x] expose dedicated Phase A queue bytes in stats (`BackLog.phaseAQueueBytes`)
  - [x] implement hard queue byte admission cap (`phase_a_queue_bytes_mib`) for bounded Phase A enqueue memory
  - [x] implement global hard watermark throttling (`phase_a_memory_hard_mib`) across download backlog + Phase A queue
  - [x] adaptive flush-latency throttling re-enabled with explicit config/tuning controls
  - [x] per-worker reusable scratch pools on decode+pack path added to reduce hot-path allocation churn
- [x] Implement large chunked segment writes and checkpoint cadence.
  - [x] keep active segment file open for streaming append
  - [x] periodic flush cadence (`kPhaseAFlushEveryBytes`)
  - [x] flush-before-manifest-checkpoint writes
  - [x] adaptive downloader throttle/backlog-cap tied to queue/flush pressure is active
- [x] Implement startup recovery/truncate to last valid Phase A frame.
  - [x] active segment recovery validates frame CRC and truncates partial/corrupt tail
- [x] Implement full crash-safe truncate/replay from last durable frame (including multi-segment rollover) for Phase A capture artifacts.
  - [x] segment rollover implemented
  - [x] startup recovery now scans/truncates all segment artifacts and reconstructs contiguous checkpoint progress
  - [x] startup emits recovery progress logs (scan start, per-file progress, overall progress/ETA, and gap diagnostics)
- [x] Validate `PHASE_A_READY` transition and replay determinism.
  - [x] `PHASE_A_READY` transition now persists durable manifest state (`state=PHASE_A_READY`) at download completion.
  - [x] progressive mode avoids strict re-download loops once capture checkpoint is at tip
  - [x] progressive serving can start once `PHASE_A_READY` is reached (without waiting for strict DB tip)
  - [x] startup checkpoint reconciliation now explicitly logs manifest checkpoint changes after replay (old -> recovered)
  - [x] deterministic checkpoint summary helper is now isolated in code (`computePhaseARecoveryCheckpoint`) with explicit duplicate/gap semantics
  - [x] startup replay now runs an order-invariance guard (equivalent inputs must yield identical recovered checkpoint summaries)
  - [x] new focused test suite `phasea_recovery_checkpoint` added and wired into `ENABLE_TESTS` with permutation/gap/base-floor coverage
  - [x] fault-injection test matrix added for replay/truncation behavior:
    - partial-tail crash truncation (idempotent on second restart),
    - CRC corruption truncation boundary,
    - repeated interrupted-tail writes before restart still recover to the same durable frame prefix,
    - multi-segment restart checkpoint stability,
    - mixed shard-generation overlap with deliberate gap (no unsafe fast-forward),
    - randomized multi-file corruption/tail profile with restart idempotence assertions,
    - live-like multi-restart capture simulation with shard-count reconfiguration per cycle and checkpoint monotonicity assertions,
    - multithreaded shard-writer abort cycles with in-flight partial tails and per-cycle replay checkpoint parity + monotonicity checks.
  - [x] live-like end-to-end chaos/fault matrix coverage for active shard-writer abort cycles is present in `phasea_recovery_checkpoint`
  - [x] regression checkpoint captured on 2026-04-21 with rollback to stable downloader path before further optimization work

### F. Phase B Implementation (History Build)

- [x] Add Phase B startup bootstrap scaffolding:
  - [x] persist a dedicated `phase_b_manifest.json` with `phase_b_checkpoint_height` + progress counters
  - [x] recover/reconcile Phase B checkpoint deterministically from durable Phase A shard segments on startup
  - [x] add startup logging for Phase B recovery scan/progress/summary
  - [x] stop legacy auto-flip of `PHASE_B_READY` in the generic `State::End` path so Phase B owns readiness semantics
- [x] Implement initial shard partitioning and external-sort run generation.
  - [x] parse tx-hash payload from durable Phase A capture frames
  - [x] partition tx-hash records into deterministic Phase B shards
  - [x] emit sorted per-shard spill runs (`phase_b_runs/run-shard-*.pbrun`)
  - [x] wire startup run-generation attempt in progressive mode when `PHASE_A_READY=1` and `PHASE_B_READY=0`
- [x] Implement initial k-way merge of shard run files into deterministic merged outputs.
  - [x] merge per-shard sorted runs into `phase_b_merged/merged-shard-*.pbmrun`
  - [x] wire startup merge attempt in progressive mode after run generation
- [x] Implement bulk DB ingest path from merged shard outputs.
  - [x] ingest merged shard records in large batches into RocksDB (`phase_b_txh:*` keys in Meta CF for initial pipeline cut)
  - [x] persist durable ingest progress in `phase_b_ingest_manifest.json` with per-shard completion markers
  - [x] wire startup ingest attempt in progressive mode after merge
- [x] Implement compaction-aware adaptive throttle loop.
  - [x] Phase B ingest now samples RocksDB compaction pressure (`pending_compaction_bytes`, L0 files, flush/write-stop flags)
  - [x] adaptive sleep + dynamic batch target reduction/growth is applied during ingest flush cycles
  - [x] startup logs now include throttle setting and total throttle events
- [x] Implement initial per-shard durable progress markers and resume for merge stage.
  - [x] persist shard completion journal in `phase_b_merge_manifest.json`
  - [x] skip/reuse already merged shard outputs on restart when manifest entries are valid
  - [x] persist run-generation replay state in `phase_b_run_manifest.json` (`completed_source_files`, checkpoint, run file counters)
- [x] Implement tip-first backfill policy option for fastest user-visible utility.
  - [x] new config `phase_b_tip_first` prioritizes newer Phase A segment files first during run generation
  - [x] startup/log output now reports run-generation ordering mode (`tip-first` vs `oldest-first`)
- [x] Implement `PHASE_B_PARTIAL` then `PHASE_B_READY` transitions.
  - [x] startup now emits explicit transition logs (`PHASE_B_PARTIAL` / `PHASE_B_READY`) based on stage completion
  - [x] `PHASE_B_READY` meta marker is set only after successful Phase B bulk ingest completion with checkpoint
  - [x] `phase_b_manifest.json` state now persists partial/ready state explicitly
- [x] Harden post-`PHASE_B_READY` startup invariants.
  - [x] `PeerMgr` startup must not fail due to missing genesis hash state once progressive startup reaches serving path.
  - [x] progressive startup must not issue txnum2txhash reads before required index state is available (or must gate those calls with deterministic readiness errors).
  - [x] tip-capture “already at tip” skip logs must be state-aware and rate-limited (single transition log + periodic summary, not high-frequency repeats).

### G. Phase C Implementation (Spend-State Correctness)

- [x] Implement progressive-only Phase C orchestration and strict-replay entry.
  - [x] Phase C orchestration now runs only when `progressive_boot_mode=progressive`.
  - [x] startup and Phase B completion paths now trigger Phase C startup when `PHASE_B_READY=1` and `PHASE_C_READY=0`.
  - [x] startup logs now include Phase C trigger/replay lines and `PHASE_C_READY` in the progressive readiness summary.
- [x] Add durable Phase C readiness/manifest state for restart-safe progression.
  - [x] persistent meta marker: `PHASE_C_READY` (Storage Meta DB key).
  - [x] persistent manifest: `phase_c_manifest.json` with `phase_c_checkpoint_height`, `state`, and `updated_at_utc`.
  - [x] manifest states added: `C_BOOTSTRAP`, `C_RUNNING`, `PHASE_C_READY`.
  - [x] Phase C readiness resets to bootstrap if Phase B is rebuilt (prevents stale full-ready semantics).
- [x] Route spend-state completion through strict replay once Phase B is complete.
  - [x] progressive Phase A append-only fast path now disables automatically after `PHASE_B_READY`.
  - [x] node re-enters strict `addBlock` replay path for spend-state/full-table parity construction.
  - [x] `PHASE_C_READY` transition now occurs on strict catch-up completion (`tip-already-synced` and `strict-replay-catchup` triggers).
- [x] Implement large batch write path and idempotent commit boundaries.
  - [x] strict replay now emits deterministic Phase C checkpoint commits with monotonic `c_commit_seq`.
  - [x] checkpoint commits are windowed by `phase_c_checkpoint_window_blocks` and persisted crash-safely in `phase_c_manifest.json`.
- [x] Implement rollback delta windows and bounded reorg rewind.
  - [x] reorg metadata now tracked with monotonic `c_reorg_epoch`.
  - [x] bounded rewind policy enforced with `phase_c_reorg_delta_window_blocks` and checkpoint rewind logging.
  - [x] deep reorg during progressive serving clears `PHASE_C_READY` and re-enters `C_RUNNING`.
- [x] Implement invariants:
  - `balance == fold(listunspent)`
  - consistent spend/unspent state per height view
  - [x] sampled HashX invariants are checked before `PHASE_C_READY` transition; failures block readiness.
- [x] Implement parity checks vs strict reference path before `PHASE_C_READY`.
  - [x] readiness transition now requires txnum->txhash probe + checkpoint parity (`phase_a`, `phase_b`, storage tip).
  - [x] readiness transition is blocked with explicit reason if parity probes fail.

### H. Phase D Implementation (Stewardship)

- [ ] Implement D scheduler with query-latency-first backoff.
- [ ] Implement resource caps (`cpu`, `mem`, `io`) and enforcement.
- [ ] Implement retention/cleanup journal with crash-safe replay.
- [ ] Implement cache warming and integrity scan tasks.
- [ ] Implement D observability and long-run debt tracking.
- [ ] Implement end-of-pipeline serving-mode promotion policy.
  - [ ] when configured, automatically promote effective serving behavior from progressive to strict after `PHASE_D_READY`.
  - [ ] persist promotion state durably (manifest/meta) so restart behavior is deterministic and does not regress back to pre-promotion semantics.
  - [ ] ensure promotion is monotonic and crash-safe (no strict/progressive flip-flop on partial runs or interrupted shutdown).

### I. API and Operator Surface

- [x] Implement `progressive_boot_mode` (`progressive|strict|dual`) config parsing.
- [x] Implement Phase A shard-count config parsing (`phase_a_shards` with `0=auto`, bounded positive override).
- [x] Implement Phase A inflight-window config parsing (`phase_a_inflight`, bounded positive integer).
- [ ] Implement all `progressive_b_*`, `progressive_c_*`, `progressive_d_*` config parsing.
  - [x] initial Phase B parsing now exists for:
    - `phase_b_shards`
    - `phase_b_run_flush_records`
    - `phase_b_merge_enable`
    - `phase_b_tip_first`
    - `phase_b_ingest_batch_records`
    - `phase_b_compaction_throttle`
  - [x] initial Phase C parsing now exists for:
    - `phase_c_checkpoint_window_blocks`
    - `phase_c_reorg_delta_window_blocks`
  - [ ] add Phase D promotion config surface (including enable/disable for automatic strict promotion after `PHASE_D_READY`).
- [x] Surface readiness in startup and stats:
  - startup log includes mode + `PHASE_A_READY`/`PHASE_B_READY`/`PHASE_C_READY`
  - `/stats` includes `Controller.Progressive Boot` map
  - startup log includes effective worker-thread selection and bitcoind RPC client count
  - startup capture log includes effective `shards` + `inflight` selections
  - `Controller.Progressive Boot` now includes `phase_b_checkpoint_height` and `phase_c_checkpoint_height`
- [x] Implement progressive-mode RPC readiness gate for the main Electrum server:
  - pre-ready calls now return `METHOD_NOT_READY` (`Code_App_MethodNotReady`)
  - payload includes `method`, `current_readiness`, `required_readiness` (JSON string in error message)
  - current implementation now enforces a staged readiness contract:
    - `server.*` available at `BOOTSTRAP`
    - core chain/tx/header/mempool and broadcast methods require `PHASE_A_READY`
    - history/status/subscription/mempool-per-script methods require `PHASE_B_READY`
    - balance/listunspent/utxo/rpa/reusable methods require `PHASE_C_READY`
- [ ] Implement full status API fields for readiness, phase, indexed coverage, and required readiness map.
  - [x] `Server` stats now expose `progressiveReadiness.current` and `progressiveReadiness.required_by_method`.
  - [x] `Server` stats now expose explicit `phase`, `phase_tip_height`, and `fully_indexed_height`.
- [ ] Implement strict/progressive/dual endpoint behavior exactly as specified.
  - [x] progressive startup no longer requires strict indexed tip parity before exposing the server
  - [ ] full strict/progressive/dual endpoint matrix still pending
- [ ] Enforce readiness-safe internal call paths during startup.
  - [ ] no method path may issue txnum-dependent reads before the corresponding readiness/index guarantees are satisfied.
  - [ ] readiness failures must surface as deterministic contract errors, not backend DB-range errors.
- [ ] Define and implement txindex verification policy by effective mode/readiness.
  - [x] progressive pre-promotion path may defer strict txindex probe when indices are intentionally incomplete.
  - [ ] strict-effective path (explicit strict boot or post-Phase-D promoted strict behavior) must run strict txindex verification and fail clearly on violation.
  - [x] startup logs must state which txindex verification policy was applied and why.
- [ ] Add operator docs for startup, tuning, and recovery procedures.

### J. Benchmark Harness and Validation

- [ ] Implement standardized benchmark runner matching Section 5.5 protocol.
- [x] Implement standardized benchmark runner matching Section 5.5 protocol.
  - [x] `btc-node` now includes `make fulcrum-bench <folder-or-path>` for timed, repeatable benchmark captures.
  - [x] `btc-node` now includes `make fulcrum-bench-compare <baseline> <test>` for aggregate comparison across runs.
- [x] Capture required metrics and produce comparable summaries (median-focused).
  - [x] benchmark metadata captures window throughput (`blocks_per_sec`) and logged throughput summaries.
- [ ] Add crash/restart fault-injection tests per phase.
- [ ] Add reorg fault-injection tests for B and C.
- [ ] Add long-run (24h+) maintenance stability test with Phase D active.

### K. Rollout and Release

- [ ] Ship MVP with `progressive` mode and sequential `A -> B -> C` default.
- [ ] Keep overlap (`B || C`) disabled by default behind explicit advanced flag.
- [ ] Validate on at least two hardware classes before default tuning changes.
- [ ] Publish migration notes and client compatibility guidance.

### L. Definition of Done

- [ ] Fastest initial utility target met (`PHASE_A_READY` + `PHASE_B_PARTIAL`).
- [ ] Full wallet-correct readiness reached (`PHASE_C_READY`) with invariant parity.
- [ ] No correctness regressions vs strict mode.
- [ ] No unacceptable foreground latency regression with Phase D enabled under defaults.
- [ ] Post-`PHASE_B_READY` restarts are operationally clean:
  - [ ] no PeerMgr/genesis bootstrap failure
  - [ ] no txnum2txhash out-of-range startup errors
  - [ ] no uncontrolled repeated readiness/tip-skip log spam
- [ ] If automatic strict promotion is enabled, post-`PHASE_D_READY` behavior is strict-equivalent and restart-stable:
  - [ ] effective serving mode persists across restart (no regression to pre-promotion semantics).
  - [ ] strict txindex verification is active after promotion and produces deterministic pass/fail behavior.
