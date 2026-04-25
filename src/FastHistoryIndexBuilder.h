//
// Fulcrum - A fast & nimble SPV Server for Bitcoin Cash
// Copyright (C) 2019-2026 Calin A. Culianu <calin.culianu@gmail.com>
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with this program (see LICENSE.txt).  If not, see
// <https://www.gnu.org/licenses/>.
//
#pragma once

#include "BlockScanner.h"

#include <QByteArray>
#include <QObject>
#include <QString>

#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <vector>

class BitcoinDMgr;
class Storage;
namespace rocksdb { class WriteBatch; }

/// Drives PhaseC-HistoryIndexBuild of the snapshot-fast-sync pipeline (see
/// `enhancements/01-snapshot-fast-sync-spec.md`).
///
/// Responsibilities:
///   1. Pre-pass: scan Phase A `.paseg` files to build a `(height → txNum0)`
///      prefix-sum map via `PhaseASegmentReader::buildTxNum0PrefixSum`.
///   2. Main scan: for each block height in `[startHeight, endHeight]`,
///      fetch `getblockhash` + `getblock <hash> 3` from bitcoind, parse the
///      response via `BlockScanner::parseGetBlockV3`, and apply it to a
///      rocksdb::WriteBatch via `Storage::applyFastSyncBlock`.
///   3. Commit batches of ~100 blocks at a time with WAL disabled.
///   4. Call `Storage::finalizeFastSync` once the last batch commits.
///   5. Emit `finished(ok, msg)`.
///
/// Parallelism model: up to `inFlightDepth` RPC chains (getblockhash → getblock v=3 → parse)
/// run concurrently. Because bitcoind processes each connection's requests sequentially, the
/// real concurrency comes from BitcoinDMgr's multi-client pool — different heights can be
/// fetched against different bitcoind TCP connections in parallel.
///
/// The writer side (`Storage::applyFastSyncBlock`) is strictly sequential: the `headers` and
/// `txnum2txhash` column families are DBRecordArray-backed, which means strictly-increasing
/// record numbers. We enforce in-order writes via a reorder buffer (`completed` map):
/// parsed blocks are keyed by height and drained in ascending order to the writer whenever
/// the next-expected height becomes available.
///
/// On error at any stage, the builder latches a `cancelled` flag so stale in-flight RPC
/// callbacks become no-ops, then emits `finished(false, err)` once.
///
/// Thread affinity: this QObject lives on the Controller thread. All callbacks from
/// `BitcoinDMgr` are queued back to the same thread, so no additional synchronization is
/// required across the builder's internal state.
class FastHistoryIndexBuilder : public QObject
{
    Q_OBJECT
public:
    /// @param bdmgr          Bitcoin RPC manager — lifetime must outlive this object.
    /// @param storage        Storage instance to write into.
    /// @param segmentDir     Absolute path to `datadir/phase_a_segments/`.
    /// @param startHeight    First block height to fetch & index (inclusive). Typically 0.
    /// @param endHeight      Last block height to fetch & index (inclusive).
    /// @param inFlightDepth  Max concurrent RPC chains. 0 = pick a sensible default (4).
    ///                       Larger values parallelize across bitcoind RPC connections but
    ///                       also increase peak memory (one ParsedBlock per in-flight height).
    /// @param supplementalNTx Optional (height -> nTx) supplement used by the pre-pass to
    ///                       cover heights beyond the `.paseg` files' coverage. This is the
    ///                       escape hatch for Stage 2 auto-dump's race: when Phase A finished
    ///                       at height M but bitcoind advanced during `dumptxoutset` so the
    ///                       snapshot is anchored at N > M, the Controller pre-fetches
    ///                       `nTx` for heights (M, N] from bitcoind and passes it here. Map
    ///                       entries outside (Phase A maxHeight, endHeight] are ignored.
    /// @param snapshotBaseHash Authoritative hash at `endHeight` — the snapshot base block
    ///                       (from `dumptxoutset`'s result). If non-empty, used instead of
    ///                       Phase A's captured-max hash for the reorg pre-flight check. This
    ///                       matters when `fastsync_tip_offset > 0`: Phase A captures up to
    ///                       bitcoind's live tip, but the snapshot and main scan are anchored
    ///                       below that. Without this parameter the pre-flight would reject
    ///                       snapshots whose Phase A maxHeight gets tip-reorged even though
    ///                       the deeply-anchored snapshot base is fine. Pass as raw 32-byte
    ///                       big-endian display form (same as `blockHashByHeight` entries).
    /// @param parent         QObject parent — typically the Controller.
    FastHistoryIndexBuilder(BitcoinDMgr *bdmgr,
                            Storage *storage,
                            QString segmentDir,
                            uint32_t startHeight,
                            uint32_t endHeight,
                            unsigned inFlightDepth,
                            std::map<uint32_t, uint32_t> supplementalNTx = {},
                            QByteArray snapshotBaseHash = {},
                            QObject *parent = nullptr);
    ~FastHistoryIndexBuilder() override;

    /// Optional checkpointing settings. When configured (via `setCheckpointSettings`)
    /// the builder periodically writes `phase_c_progress_manifest.json` so a hard
    /// crash mid-Phase-C can resume from `last_completed_height + 1` rather than
    /// re-running the entire scan. See `enhancements/04-phase-c-resumability-design.md`
    /// §5 for the protocol.
    struct CheckpointSettings {
        QString runId;                  ///< UUID without braces; pairs the manifest with the meta-CF sidecar.
        QString manifestPath;           ///< Absolute path to `phase_c_progress_manifest.json`. Empty → checkpointing disabled.
        quint32 snapshotBaseHeight = 0; ///< Persisted in the manifest for resume-time validation.
        QByteArray snapshotBaseHashHex; ///< 64-char lower-case hex (BE display form).
        unsigned blockInterval = 0;     ///< Block-count cadence; 0 = block cadence disabled.
        unsigned timeSecs = 0;          ///< Time cadence in seconds; 0 = time cadence disabled.
    };
    /// Configure checkpointing. Must be called BEFORE `start()`. With both
    /// `blockInterval` and `timeSecs` zero, no checkpoints are written even
    /// if `manifestPath` is set (gives operators a clean way to disable).
    void setCheckpointSettings(CheckpointSettings settings);

    /// Kick off the pipeline. The pre-pass runs synchronously (fast, local-disk), then a
    /// reorg-safety getblockheader RPC is dispatched against the hash captured at the
    /// maximum Phase A height. If that block is still in bitcoind's canonical chain, the
    /// first `inFlightDepth` getblockhash RPCs for the main scan are fired. Otherwise
    /// (reorg detected) the builder emits `finished(false, "reorg detected ...")` — this
    /// avoids writing a single DRA byte with stale data, since the whole prefix sum is
    /// derived from now-orphaned `.paseg` frames.
    ///
    /// Returns immediately. Observe the `progress` and `finished` signals for completion.
    /// Returns false if the pre-pass failed (bad .paseg files, height range inconsistent
    /// with prefix-sum map). On false, `*errorOut` is populated. The reorg check's
    /// verdict is delivered asynchronously via the `finished` signal — `start()` itself
    /// returns true as soon as the check's RPC is in flight.
    bool start(QString *errorOut);

signals:
    /// Emitted periodically during the main scan. `currentHeight` is the last height
    /// successfully written; `totalBlocks` is `endHeight + 1` (the absolute target — total
    /// blocks 0..endHeight inclusive). The absolute target is the right denominator for
    /// percent display: progress is "where we are in the snapshot range" regardless of
    /// whether this is a fresh run starting from height 0 or a resume run starting from
    /// `last_completed_height + 1`. Using a relative range would make the percent jump
    /// past 100% on resume because `currentHeight` is absolute, not zero-relative.
    /// `cumulativeTxs` is the total transaction count written across [startHeight,
    /// currentHeight] so far (suitable for computing txs/sec via delta between pings);
    /// `blockTimeUnix` is the time field from the block header, 0 if unavailable.
    ///
    /// Why `blockTimeUnix` is in the signal (not looked up from storage): at the moment the
    /// signal fires, the block's header write is still buffered in the builder's
    /// RocksDB::WriteBatch — `Storage::headerForHeight(currentHeight)` would return nullopt
    /// until the next `commitBatch` flushes. Passing the time here avoids that race.
    void progress(uint32_t currentHeight, uint32_t totalBlocks, quint64 cumulativeTxs,
                  quint32 blockTimeUnix);

    /// Emitted exactly once when the pipeline terminates.
    ///   @param ok       true on success (finalizeFastSync returned OK)
    ///   @param message  empty on success; error details on failure
    void finished(bool ok, QString message);

private:
    /// Fire the `getblockheader <maxHeightHash>` pre-flight check. The result callback either
    /// kicks off the main scan (on canonical confirmation) or attempts reorg recovery
    /// (on orphan confirmation). Safe no-op if `maxHashHex` is empty — skips the check
    /// and proceeds directly to pumpFetches, which matches legacy behavior for segment
    /// dirs that lack blockHash data (e.g. unit tests that only write test frames).
    void submitReorgCheck(const QByteArray &maxHashHex, uint32_t maxHeight);

    // ----- Reorg recovery (Phase A tip catch-up) -----
    //
    // If the pre-flight check reports the Phase A tip was orphaned (confirmations < 0),
    // we try to patch the in-memory prefix-sum map by fetching canonical nTx/hash from
    // bitcoind for the reorged range, rather than aborting the fast-sync. The on-disk
    // `.paseg` files are NOT rewritten — the patch only needs to survive this one
    // PhaseC-HistoryIndexBuild run; any hard-crash restart re-runs Phase A from scratch via the
    // normal crash-wipe path, so the patch being in-memory-only is intentional.
    //
    // State machine:
    //   submitReorgCheck fails  →  beginReorgRecovery()
    //                             →  searchReorgSplit(startCandidate)  (async, getblockheader)
    //                               on canonical:
    //                                  startCanonicalCapture(splitH)   (async, getblockhash+getblock)
    //                                    when range fetched:
    //                                       applyPrefixSumPatch()
    //                                       resumeMainScan()            (pumpFetches)
    //                               on orphan: searchReorgSplit(candidate-1)
    //                               on depth cap / retry budget exhausted / RPC error:
    //                                 finishWithError — falls back to strict replay.

    /// Entry point when pre-flight detects a reorg at the Phase A tip. Consumes one
    /// retry budget credit and kicks off searchReorgSplit; on failure (no credits
    /// left / recovery pre-conditions unmet) finishes with a descriptive error.
    void beginReorgRecovery(const QByteArray &rejectedHashHex, long long rejectedConfirmations);
    /// Probe `getblockheader(blockHashByHeight[candidate])`. If canonical → split
    /// found; if orphan → recurse on `candidate-1` up to `kReorgRecoveryDepthCap`
    /// heights. On error or depth-cap exhaustion: finishWithError.
    void searchReorgSplit(uint32_t candidate);
    /// Fetch canonical `nTx` + block hash for every height in `(splitH, originalMaxHeight]`
    /// via `getblockhash` + `getblock verbosity=1`. Uses a small in-flight window so we
    /// don't over-serialize; populates `canonicalNTx_` and `canonicalHash_` in-order.
    void startCanonicalCapture(uint32_t splitH);
    /// Pump the capture phase's in-flight window up to `kReorgCaptureInFlight`.
    void pumpReorgCapture();
    /// Once all heights in the capture range have responded, rewrite `txNum0ByHeight`
    /// from `splitH+1` onwards using the canonical nTx values, update the in-memory
    /// `maxHeightHash_` cache, then resume the main scan via pumpFetches().
    void applyPrefixSumPatch();
    /// Ensure in-flight RPC chains are topped up to `inFlightDepth`. Called after every
    /// successful write so completed heights free up a slot for new fetches.
    void pumpFetches();
    /// Fire a getblockhash for a specific height; the chain proceeds to getblock v=3 on success.
    void fireFetchForHeight(uint32_t height);
    void onBlockhashResult(uint32_t height, const QByteArray &hashHex);
    void onBlockResult(uint32_t height, const QVariantMap &response);
    void onRpcFailure(uint32_t height, const QString &where, const QString &err);
    /// Classify an RPC failure message as transient (recoverable via retry) or
    /// permanent. Transient = `bitcoind` is alive but momentarily slow/unreachable
    /// (request timeout, transport-level hiccup, connection drop). Permanent =
    /// the error is a substantive RPC-level problem (block not found, parse
    /// failure, etc.) that retries can't fix.
    bool isTransientRpcError(const QString &err) const;
    /// Schedule a retry of the getblockhash → getblock chain for `height` after
    /// an exponentially-backed-off delay. Idempotent: re-fires the entire chain
    /// from `fireFetchForHeight` (re-doing a successful getblockhash before a
    /// failed getblock is cheap, simpler than tracking which step failed).
    void scheduleRpcRetry(uint32_t height, const QString &where, unsigned attemptNumber);

    /// Decide whether a checkpoint is due (block- or time-based cadence) and
    /// write `phase_c_progress_manifest.json` if so. Cheap when no checkpoint is
    /// due (just a counter compare). Called from `onBlockResult` after each
    /// successful drain. Failures are logged and swallowed — a checkpoint
    /// write failure is non-fatal; we'll try again next cadence tick.
    void maybeCheckpoint();
    /// Build the manifest payload from current builder state and atomically
    /// write it to disk. Caller is responsible for cadence — this is the
    /// unconditional write step. Updates the meta-CF sidecar mode to
    /// `resumable` after a successful manifest write so the resume path at
    /// boot knows the on-disk state is consistent.
    bool writeCheckpointNow(QString *errorOut);
    /// Drain any consecutive heights starting from `nextWriteHeight` out of the `completed`
    /// reorder buffer into the batch. Calls `Storage::applyFastSyncBlock` in height order.
    /// Returns false on write-side error (stream has ended for this run); caller surfaces.
    bool drainCompletedBlocks(QString *errorOut);
    /// Force-commit the current batch. Mirrors the old single-threaded commit path.
    bool commitBatch(QString *errorOut);
    void finishOK();
    void finishWithError(const QString &err);

    BitcoinDMgr * const bdmgr;
    Storage * const storage;
    const QString segmentDir;
    const uint32_t startHeight;
    const uint32_t endHeight;
    const unsigned inFlightDepth;
    const std::map<uint32_t, uint32_t> supplementalNTx;
    /// Authoritative hash at endHeight from dumptxoutset (empty if caller didn't provide).
    /// Takes precedence over psum.maxHeightHash for the pre-flight check.
    const QByteArray snapshotBaseHashAtEndHeight;

    /// (height → txNum0) prefix sum; index is absolute block height.
    std::vector<quint64> txNum0ByHeight;

    /// Per-height block hash captured by Phase A (from `PhaseASegmentReader`). Used
    /// ONLY by reorg recovery to backwards-search for the split point between the
    /// captured chain and bitcoind's current canonical chain. Empty-string entries
    /// mark heights with no captured frame (gaps / below minHeight).
    std::vector<QByteArray> blockHashByHeight;
    /// Original Phase A max height — the largest height with a captured `.paseg`
    /// frame. Distinct from `endHeight` (which may be higher if gap-fill extended
    /// the range from Phase A's end to the snapshot's base height). Reorg recovery
    /// only operates within [0, originalPsumMaxHeight] since that's the range for
    /// which we have captured hashes.
    uint32_t originalPsumMaxHeight = 0;
    /// Hash we expect at endHeight to confirm the chain is still canonical. Populated
    /// during start(); used by submitReorgCheck and also carried through for log
    /// output during recovery.
    QByteArray expectedEndHash;

    /// Next height to dispatch a getblockhash for. Monotonically advances up to endHeight+1.
    uint32_t nextFetchHeight{};
    /// Next height the writer will consume. Blocks are written in strict ascending order.
    uint32_t nextWriteHeight{};
    /// How many RPC chains are currently in flight (dispatched but not yet delivered).
    unsigned inFlightCount = 0;
    /// Reorder buffer: parsed blocks awaiting in-order write. Keyed by height for O(log n)
    /// min-find. On regtest this is tiny; on mainnet bounded by `inFlightDepth`.
    std::map<uint32_t, BlockScanner::ParsedBlock> completed;

    std::unique_ptr<rocksdb::WriteBatch> batch;
    unsigned blocksInBatch = 0;
    uint64_t bytesInBatch = 0;

    /// Cumulative transactions written across all blocks in [startHeight, nextWriteHeight).
    /// Emitted in the `progress` signal so Controller can compute txs/sec between pings.
    quint64 cumulativeTxsWritten = 0;

    /// Latches on first error. Subsequent callbacks become no-ops so we don't double-emit
    /// `finished` or attempt further writes on a corrupt batch.
    bool cancelled = false;
    bool done = false;

    // ----- Transient-error retry state -------------------------------------
    /// Per-height count of in-flight retry attempts. Reset (erased) when the
    /// height successfully lands in `onBlockResult`. Bounded by
    /// `kMaxRpcRetriesPerHeight` so a height that can't be fetched even after
    /// the full backoff window surfaces as a clean abort instead of looping.
    std::map<uint32_t, unsigned> rpcRetriesPerHeight;
    /// Total transient retries consumed across all heights this run. The
    /// per-height budget catches "this specific block is wedged"; the global
    /// budget catches "bitcoind is fundamentally broken right now" — without
    /// it, a slow node could trickle through `kMaxRpcRetriesPerHeight` retries
    /// at every single height for hours and never make real progress.
    unsigned totalRpcRetries = 0;

    // ----- Checkpoint state ------------------------------------------------
    /// Settings populated by `setCheckpointSettings`. Empty `manifestPath`
    /// means "checkpointing disabled" — `maybeCheckpoint` becomes a no-op.
    std::optional<CheckpointSettings> checkpointSettings;
    /// Last height at which a checkpoint was written. Compared against
    /// `nextWriteHeight - 1` to decide block-cadence ticks.
    quint32 lastCheckpointHeight = 0;
    /// Monotonic timestamp (msecs since epoch — `QDateTime::currentMSecsSinceEpoch`)
    /// of the last successful checkpoint write OR builder start. Compared
    /// against `now` to decide time-cadence ticks.
    qint64 lastCheckpointMsecs = 0;

    // ----- Reorg-recovery state (populated only when pre-flight fires recovery) -----
    /// Number of recovery attempts consumed in THIS builder invocation. Bounded by
    /// kMaxReorgRecoveryAttempts to avoid looping forever against an unstable
    /// bitcoind (each attempt fires O(reorgDepth) RPCs).
    unsigned reorgRecoveryAttempts = 0;
    /// Canonical nTx per height, populated during startCanonicalCapture. Keyed by
    /// height, covers `(splitH, originalPsumMaxHeight]` once capture completes.
    std::map<uint32_t, uint32_t> canonicalNTx;
    /// Canonical block hash per height in the recovery capture range. Parallel to
    /// canonicalNTx. Stored in big-endian display form (matches `blockHashByHeight`).
    std::map<uint32_t, QByteArray> canonicalHashByHeight;
    /// Split height — first height whose Phase A hash is still canonical. Everything
    /// above it is reorged. Set by searchReorgSplit, consumed by capture + patch.
    uint32_t reorgSplitHeight = 0;
    /// True while searchReorgSplit / startCanonicalCapture / applyPrefixSumPatch are
    /// the active control flow. Exists mainly so late-arriving main-scan callbacks
    /// (there shouldn't be any since recovery only runs before pumpFetches, but
    /// defensive) are ignored.
    bool reorgRecoveryActive = false;
    /// Capture-phase pump state: next height to dispatch a getblockhash for, and
    /// in-flight count bounded by `kReorgCaptureInFlight`.
    uint32_t reorgCaptureNextHeight = 0;
    unsigned reorgCaptureInFlightCount = 0;

    /// Commit the current batch whenever it reaches either threshold.
    static constexpr unsigned kBatchBlockThreshold = 100;
    static constexpr uint64_t kBatchByteThreshold = 32u * 1024u * 1024u; // 32 MiB
    /// Fallback default for inFlightDepth when caller passes 0. Matches BitcoinDMgr's default
    /// bdNClients — one RPC per connection keeps the pool busy without over-saturating.
    static constexpr unsigned kDefaultInFlightDepth = 4;
    /// Max reorg recovery attempts per builder invocation. 1 is enough — a second
    /// failed recovery almost always means the chain is actively thrashing, at which
    /// point strict-fallback is the right call and another retry would just waste
    /// RPCs while being equally likely to fail.
    static constexpr unsigned kMaxReorgRecoveryAttempts = 1;
    /// Maximum reorg depth we try to recover from. Anything deeper is almost
    /// certainly a chain swap or bitcoind misconfiguration rather than a natural
    /// reorg — strict replay is the right call. (Bitcoin mainnet's deepest historical
    /// reorg is 53 blocks in 2013; post-2014 nothing has exceeded 6 blocks.)
    static constexpr uint32_t kReorgRecoveryDepthCap = 100;
    /// Max concurrent getblockhash+getblock pairs during recovery capture. Small
    /// fixed cap because the range is bounded by `kReorgRecoveryDepthCap` anyway.
    static constexpr unsigned kReorgCaptureInFlight = 4;

    // ----- Transient-error retry tunables ----------------------------------
    /// Per-height retry budget for transient RPC failures. 5 attempts × the
    /// exponential delay schedule below covers ~62 s of cumulative backoff,
    /// long enough to ride out short bitcoind load spikes (compaction churn,
    /// peer reconnects) without hiding a genuinely broken node behind hours
    /// of useless retries.
    static constexpr unsigned kMaxRpcRetriesPerHeight = 5;
    /// Global retry budget across all heights. Sized for a long mainnet sync
    /// where a handful of transient hiccups per million blocks is plausible.
    /// Hitting this means bitcoind is consistently misbehaving and falling
    /// out to the existing crash-wipe / strict-fallback path is correct.
    static constexpr unsigned kMaxTotalRpcRetries = 200;
    /// Initial backoff before the first retry. Doubles each subsequent attempt
    /// (2 s → 4 s → 8 s → 16 s → 32 s, capped at `kMaxRpcRetryDelayMs`). Plus
    /// ±25 % jitter so concurrent in-flight requests don't synchronise their
    /// retries into a thundering herd.
    static constexpr int kInitialRpcRetryDelayMs = 2'000;
    /// Cap on the per-attempt delay. Beyond a minute we'd rather give up the
    /// retry budget and abort cleanly than sit on a wedged RPC chain.
    static constexpr int kMaxRpcRetryDelayMs = 60'000;
};
