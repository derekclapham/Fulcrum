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
#include "FastHistoryIndexBuilder.h"

#include "BitcoinD.h"
#include "BlockScanner.h"
#include "Logger.h"
#include "Mixins.h"
#include "PhaseASegmentReader.h"
#include "Storage.h"
#include "Util.h"

#include <rocksdb/write_batch.h>

#include <QByteArray>
#include <QVariantList>
#include <QVariantMap>

FastHistoryIndexBuilder::FastHistoryIndexBuilder(BitcoinDMgr *bdmgr_,
                                                 Storage *storage_,
                                                 QString segmentDir_,
                                                 uint32_t startHeight_,
                                                 uint32_t endHeight_,
                                                 QObject *parent)
    : QObject(parent),
      bdmgr(bdmgr_),
      storage(storage_),
      segmentDir(std::move(segmentDir_)),
      startHeight(startHeight_),
      endHeight(endHeight_)
{
}

FastHistoryIndexBuilder::~FastHistoryIndexBuilder() = default;

bool FastHistoryIndexBuilder::start(QString *errorOut)
{
    if (!bdmgr || !storage) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: null bdmgr or storage");
        return false;
    }
    if (startHeight > endHeight) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: startHeight %1 > endHeight %2")
                                      .arg(startHeight).arg(endHeight);
        return false;
    }
    if (done) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: already finished (reuse not supported)");
        return false;
    }

    // --- Pre-pass: build the (height → txNum0) prefix-sum map from .paseg files.
    // This is fast (~seconds on mainnet) and does no bitcoind I/O.
    PhaseASegmentReader::PrefixSumResult psum;
    QString psumErr;
    Log() << "FAST-C.3: building (height → txNum0) prefix-sum from " << segmentDir;
    const Tic tPsum;
    if (!PhaseASegmentReader::buildTxNum0PrefixSum(segmentDir, &psum, &psumErr)) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: prefix-sum pre-pass failed: %1").arg(psumErr);
        return false;
    }
    if (psum.hasGap) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: Phase A segments have gaps — fast-sync cannot proceed");
        return false;
    }
    if (psum.maxHeight < endHeight) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: Phase A covers only up to height %1, need %2")
                                      .arg(psum.maxHeight).arg(endHeight);
        return false;
    }
    txNum0ByHeight = std::move(psum.txNum0ByHeight);
    Log() << "FAST-C.3: prefix-sum ready — " << psum.totalTxCount << " transactions across "
          << (psum.maxHeight + 1) << " blocks (" << tPsum.msecStr() << " ms)";

    // --- Prepare the first WriteBatch. We carry it across RPC callbacks until it hits the
    // batch-block/byte threshold, then commit + reset.
    batch = std::make_unique<rocksdb::WriteBatch>();
    blocksInBatch = 0;
    bytesInBatch = 0;
    nextHeight = startHeight;

    Log() << "FAST-C.3: main scan starting [" << startHeight << ", " << endHeight << "]";

    // Kick off the first RPC. All subsequent fetches are driven by completion callbacks.
    fetchNext();
    return true;
}

void FastHistoryIndexBuilder::fetchNext()
{
    if (done) return;

    if (nextHeight > endHeight) {
        // Done with main scan. Commit any remaining batch, then finalize.
        QString err;
        if (blocksInBatch > 0 && !commitBatch(&err)) {
            finishWithError(QStringLiteral("final batch commit failed: %1").arg(err));
            return;
        }
        if (!storage->finalizeFastSync(&err)) {
            finishWithError(QStringLiteral("finalizeFastSync failed: %1").arg(err));
            return;
        }
        finishOK();
        return;
    }

    const uint32_t h = nextHeight;
    auto onSuccess = [this, h](const RPC::Message &resp) {
        if (done) return;
        const QByteArray hashHex = resp.result().toByteArray();
        onBlockhashResult(h, hashHex);
    };
    auto onError = [this, h](const RPC::Message &resp) {
        if (done) return;
        onRpcFailure(h, QStringLiteral("getblockhash"), resp.errorMessage());
    };
    auto onFail = [this, h](const RPC::Message::Id &, const QString &msg) {
        if (done) return;
        onRpcFailure(h, QStringLiteral("getblockhash"), msg);
    };

    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockhash"),
                         QVariantList{qulonglong(h)},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::onBlockhashResult(uint32_t height, const QByteArray &hashHex)
{
    if (done) return;
    // bitcoind returns the hash in display hex (big-endian order). getblock accepts the same
    // representation verbatim, so we pass it through without decoding here.
    auto onSuccess = [this, height](const RPC::Message &resp) {
        if (done) return;
        const QVariantMap m = resp.result().toMap();
        onBlockResult(height, m);
    };
    auto onError = [this, height](const RPC::Message &resp) {
        if (done) return;
        onRpcFailure(height, QStringLiteral("getblock v=3"), resp.errorMessage());
    };
    auto onFail = [this, height](const RPC::Message::Id &, const QString &msg) {
        if (done) return;
        onRpcFailure(height, QStringLiteral("getblock v=3"), msg);
    };

    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblock"),
                         QVariantList{QString::fromLatin1(hashHex), qulonglong(3)},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::onBlockResult(uint32_t height, const QVariantMap &response)
{
    if (done) return;

    BlockScanner::ParsedBlock parsed;
    QString parseErr;
    if (!BlockScanner::parseGetBlockV3(response, &parsed, &parseErr)) {
        finishWithError(QStringLiteral("block %1 parse failed: %2").arg(height).arg(parseErr));
        return;
    }
    if (parsed.height != height) {
        finishWithError(QStringLiteral("block %1: bitcoind returned height %2 (possible reorg mid-sync)")
                            .arg(height).arg(parsed.height));
        return;
    }

    // Resolve txNum0 from the pre-pass map.
    if (height >= txNum0ByHeight.size()) {
        finishWithError(QStringLiteral("block %1: out of range in prefix-sum map (map size %2)")
                            .arg(height).arg(txNum0ByHeight.size()));
        return;
    }
    const quint64 txNum0 = txNum0ByHeight[height];

    QString applyErr;
    if (!storage->applyFastSyncBlock(height, txNum0, parsed, *batch, &applyErr)) {
        finishWithError(QStringLiteral("applyFastSyncBlock(%1) failed: %2").arg(height).arg(applyErr));
        return;
    }

    // Rough size accounting. WriteBatch::GetDataSize is authoritative if we want to be
    // precise; a running estimate based on parsed block size is good enough for cadence
    // control. We approximate as "number of tx hashes + scripts" to avoid a per-block
    // measurement cost, scaled by a constant factor picked from traditional Phase C ratios.
    bytesInBatch += static_cast<uint64_t>(batch->GetDataSize());
    ++blocksInBatch;

    // Emit progress every 1000 blocks to avoid log spam.
    if (blocksInBatch > 0 && (height % 1000u == 0u)) {
        emit progress(height, endHeight - startHeight + 1u);
    }

    // Commit if we've hit either threshold. Note bytesInBatch is the *latest* data size
    // (includes all un-committed writes), not a per-block delta.
    if (blocksInBatch >= kBatchBlockThreshold || bytesInBatch >= kBatchByteThreshold) {
        QString commitErr;
        if (!commitBatch(&commitErr)) {
            finishWithError(QStringLiteral("batch commit at block %1 failed: %2").arg(height).arg(commitErr));
            return;
        }
    }

    ++nextHeight;
    // Fire the next request synchronously (within the current callback). It's safe because
    // submitRequest is non-blocking — it enqueues to the BitcoinDMgr thread. The callback
    // is then marshaled back here asynchronously.
    fetchNext();
}

void FastHistoryIndexBuilder::onRpcFailure(uint32_t height, const QString &where, const QString &err)
{
    finishWithError(QStringLiteral("%1 at block %2 failed: %3").arg(where).arg(height).arg(err));
}

bool FastHistoryIndexBuilder::commitBatch(QString *errorOut)
{
    // We call through storage's own write path rather than reaching into rocksdb directly,
    // because the right WriteOptions (WAL disabled during replay) live in storage. Today
    // Storage doesn't expose a public "commit this batch" method, so we keep the batch
    // owned here and commit via storage's helper once that exists. For now, the batch is
    // populated via Storage::applyFastSyncBlock and persisted via Storage::commitFastSyncBatch.
    QString err;
    if (!storage->commitFastSyncBatch(*batch, &err)) {
        if (errorOut) *errorOut = err;
        return false;
    }
    batch->Clear();
    blocksInBatch = 0;
    bytesInBatch = 0;
    return true;
}

void FastHistoryIndexBuilder::finishOK()
{
    done = true;
    Log() << "FAST-C.3 complete: " << (endHeight - startHeight + 1u) << " blocks indexed";
    emit finished(true, QString());
}

void FastHistoryIndexBuilder::finishWithError(const QString &err)
{
    if (done) return;
    done = true;
    Warning() << "FAST-C.3 aborted: " << err;
    emit finished(false, err);
}
