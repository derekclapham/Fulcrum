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

#include <QByteArray>
#include <QObject>
#include <QString>

#include <cstdint>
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
/// Current implementation is SEQUENTIAL — one in-flight RPC at a time,
/// chained via callbacks on the Controller thread. Parallelism across
/// block ranges is a follow-up optimization: the writer path (DBRecordArray
/// appends) is strictly sequential, so parallelism can only target the
/// parser side (getblock → parseGetBlockV3). This class's public shape
/// already allows that future change without API churn.
///
/// Thread affinity: this QObject lives on the Controller thread. All
/// callbacks from `BitcoinDMgr` are queued back to the same thread. Batch
/// commits block that thread briefly (a few ms per ~100-block commit).
class FastHistoryIndexBuilder : public QObject
{
    Q_OBJECT
public:
    /// @param bdmgr        Bitcoin RPC manager — lifetime must outlive this object.
    /// @param storage      Storage instance to write into.
    /// @param segmentDir   Absolute path to `datadir/phase_a_segments/`.
    /// @param startHeight  First block height to fetch & index (inclusive). Typically 0.
    /// @param endHeight    Last block height to fetch & index (inclusive). For fast-sync
    ///                     this is `snapshotHeight - reorgBuffer` so that FAST-C.5's
    ///                     tip catch-up produces undo info for the reorg-protection window.
    /// @param parent       QObject parent — typically the Controller.
    FastHistoryIndexBuilder(BitcoinDMgr *bdmgr,
                            Storage *storage,
                            QString segmentDir,
                            uint32_t startHeight,
                            uint32_t endHeight,
                            QObject *parent = nullptr);
    ~FastHistoryIndexBuilder() override;

    /// Kick off the pipeline. The pre-pass runs synchronously (fast, local-disk),
    /// then the first `getblockhash` RPC is fired. Returns immediately — observe
    /// the `progress` and `finished` signals for completion.
    /// Returns false if the pre-pass failed (bad .paseg files, height range
    /// inconsistent with prefix-sum map). On false, `*errorOut` is populated.
    bool start(QString *errorOut);

signals:
    /// Emitted periodically during the main scan. `currentHeight` is the last
    /// height successfully written; `totalBlocks` is `endHeight - startHeight + 1`.
    void progress(uint32_t currentHeight, uint32_t totalBlocks);

    /// Emitted exactly once when the pipeline terminates.
    ///   @param ok       true on success (finalizeFastSync returned OK)
    ///   @param message  empty on success; error details on failure
    void finished(bool ok, QString message);

private:
    void fetchNext();
    void onBlockhashResult(uint32_t height, const QByteArray &hashHex);
    void onBlockResult(uint32_t height, const QVariantMap &response);
    void onRpcFailure(uint32_t height, const QString &where, const QString &err);
    bool commitBatch(QString *errorOut);
    void finishOK();
    void finishWithError(const QString &err);

    BitcoinDMgr * const bdmgr;
    Storage * const storage;
    const QString segmentDir;
    const uint32_t startHeight;
    const uint32_t endHeight;

    /// (height → txNum0) prefix sum; index is absolute block height.
    std::vector<quint64> txNum0ByHeight;

    uint32_t nextHeight{};
    std::unique_ptr<rocksdb::WriteBatch> batch;
    unsigned blocksInBatch = 0;
    uint64_t bytesInBatch = 0;

    bool done = false;

    /// Commit the current batch whenever it reaches either threshold.
    static constexpr unsigned kBatchBlockThreshold = 100;
    static constexpr uint64_t kBatchByteThreshold = 32u * 1024u * 1024u; // 32 MiB
};
