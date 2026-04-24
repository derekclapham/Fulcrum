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
#include <vector>

class BitcoinDMgr;
class Storage;
namespace rocksdb { class WriteBatch; }

/// Drives FAST-C.3 of the snapshot-fast-sync pipeline (see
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
    /// @param parent         QObject parent — typically the Controller.
    FastHistoryIndexBuilder(BitcoinDMgr *bdmgr,
                            Storage *storage,
                            QString segmentDir,
                            uint32_t startHeight,
                            uint32_t endHeight,
                            unsigned inFlightDepth,
                            std::map<uint32_t, uint32_t> supplementalNTx = {},
                            QObject *parent = nullptr);
    ~FastHistoryIndexBuilder() override;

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
    /// successfully written; `totalBlocks` is `endHeight - startHeight + 1`; `cumulativeTxs`
    /// is the total transaction count written across [startHeight, currentHeight] so far
    /// (suitable for computing txs/sec via delta between pings); `blockTimeUnix` is the
    /// time field from the block header, 0 if unavailable.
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
    /// kicks off the main scan (on canonical confirmation) or emits `finished(false, ...)`
    /// (on reorg / RPC error). Safe no-op if `maxHashHex` is empty — skips the check and
    /// proceeds directly to pumpFetches, which matches legacy behavior for segment dirs
    /// that lack blockHash data (e.g. unit tests that only write test frames).
    void submitReorgCheck(const QByteArray &maxHashHex, uint32_t maxHeight);
    /// Ensure in-flight RPC chains are topped up to `inFlightDepth`. Called after every
    /// successful write so completed heights free up a slot for new fetches.
    void pumpFetches();
    /// Fire a getblockhash for a specific height; the chain proceeds to getblock v=3 on success.
    void fireFetchForHeight(uint32_t height);
    void onBlockhashResult(uint32_t height, const QByteArray &hashHex);
    void onBlockResult(uint32_t height, const QVariantMap &response);
    void onRpcFailure(uint32_t height, const QString &where, const QString &err);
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

    /// (height → txNum0) prefix sum; index is absolute block height.
    std::vector<quint64> txNum0ByHeight;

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

    /// Commit the current batch whenever it reaches either threshold.
    static constexpr unsigned kBatchBlockThreshold = 100;
    static constexpr uint64_t kBatchByteThreshold = 32u * 1024u * 1024u; // 32 MiB
    /// Fallback default for inFlightDepth when caller passes 0. Matches BitcoinDMgr's default
    /// bdNClients — one RPC per connection keeps the pool busy without over-saturating.
    static constexpr unsigned kDefaultInFlightDepth = 4;
};
