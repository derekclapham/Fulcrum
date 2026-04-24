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

#include "bitcoin/crypto/common.h"  // ReadLE32 — extracting block time field from header

#include <rocksdb/write_batch.h>

#include <QByteArray>
#include <QVariantList>
#include <QVariantMap>

#include <algorithm>
#include <utility>

FastHistoryIndexBuilder::FastHistoryIndexBuilder(BitcoinDMgr *bdmgr_,
                                                 Storage *storage_,
                                                 QString segmentDir_,
                                                 uint32_t startHeight_,
                                                 uint32_t endHeight_,
                                                 unsigned inFlightDepth_,
                                                 std::map<uint32_t, uint32_t> supplementalNTx_,
                                                 QObject *parent)
    : QObject(parent),
      bdmgr(bdmgr_),
      storage(storage_),
      segmentDir(std::move(segmentDir_)),
      startHeight(startHeight_),
      endHeight(endHeight_),
      inFlightDepth(inFlightDepth_ > 0 ? inFlightDepth_ : kDefaultInFlightDepth),
      supplementalNTx(std::move(supplementalNTx_))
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
    if (done || cancelled) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: already finished (reuse not supported)");
        return false;
    }

    // --- Pre-pass: build the (height → txNum0) prefix-sum map from .paseg files.
    PhaseASegmentReader::PrefixSumResult psum;
    QString psumErr;
    Log() << "[C-HistoryIndexBuild] building (height → txNum0) prefix-sum from " << segmentDir;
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
        // Stage 2 auto-dump race: Phase A finished capturing at height M before `dumptxoutset`
        // was fired, but bitcoind advanced during the dump so the snapshot is anchored at
        // N > M. The `.paseg` files don't cover (M, N], so the pre-pass can't extract nTx
        // for those heights from disk. Controller pre-fetches nTx from bitcoind for the gap
        // heights and passes it via `supplementalNTx`; stitch it onto the prefix sum here so
        // the rest of the builder (which reads only nTx from the prefix sum) sees a fully
        // covered [0, endHeight] range.
        //
        // Invariants from PhaseASegmentReader.cpp:
        //   - psum.txNum0ByHeight has size maxHeight+1, indexed [0, maxHeight].
        //   - psum.txNum0ByHeight[h] == cumulative nTx across [0, h), EXCLUSIVE of h.
        //   - psum.totalTxCount == cumulative nTx across [0, maxHeight], INCLUSIVE of maxHeight.
        // So nTx[maxHeight] = totalTxCount - txNum0ByHeight[maxHeight], which we use to bootstrap
        // the next entry (no supplemental lookup for `maxHeight` itself — it's already in .paseg).
        const uint32_t gapStart = psum.maxHeight + 1u; // first height NOT covered by .paseg
        const uint32_t gapEnd = endHeight;              // last height we need
        // Require supplemental coverage for every height in [gapStart, gapEnd] before mutating
        // anything — a partial extension would leave an inconsistent prefix sum.
        for (uint32_t h = gapStart; h <= gapEnd; ++h) {
            if (supplementalNTx.find(h) == supplementalNTx.end()) {
                if (errorOut)
                    *errorOut = QStringLiteral("FastHistoryIndexBuilder: Phase A covers only up to height %1, "
                                               "need %2, and supplementalNTx is missing height %3 "
                                               "(Controller did not provide gap coverage)")
                                    .arg(psum.maxHeight).arg(endHeight).arg(h);
                return false;
            }
        }
        psum.txNum0ByHeight.reserve(size_t(gapEnd) + 1u);
        // The first new entry is txNum0ByHeight[gapStart] = cumulative nTx across [0, gapStart),
        // which equals psum.totalTxCount (inclusive of maxHeight).
        quint64 running = psum.totalTxCount;
        for (uint32_t h = gapStart; h <= gapEnd; ++h) {
            psum.txNum0ByHeight.push_back(running);
            running += quint64(supplementalNTx.at(h));
        }
        psum.maxHeight = gapEnd;
        psum.totalTxCount = running; // now inclusive of new max
        Log() << "[C-HistoryIndexBuild] pre-pass: filled " << (gapEnd - gapStart + 1u) << "-block gap from bitcoind "
              << "(heights " << gapStart << ".." << gapEnd
              << ", snapshot advanced past Phase A end).";
    }
    txNum0ByHeight = std::move(psum.txNum0ByHeight);
    Log() << "[C-HistoryIndexBuild] prefix-sum ready — " << psum.totalTxCount << " transactions across "
          << (psum.maxHeight + 1) << " blocks (" << tPsum.msecStr() << " ms)";

    // --- Prepare the writer-side batch. Same batch handling as before — flushed whenever it
    //     crosses kBatchBlockThreshold or kBatchByteThreshold.
    batch = std::make_unique<rocksdb::WriteBatch>();
    blocksInBatch = 0;
    bytesInBatch = 0;
    nextFetchHeight = startHeight;
    nextWriteHeight = startHeight;
    inFlightCount = 0;

    // --- Reorg-safety pre-flight. Phase A's `.paseg` frames record the block hash at
    // each captured height; if the hash at our maxHeight was orphaned by a chain reorg
    // between Phase A end and now, the entire `txNum0ByHeight` prefix-sum is stale and
    // writing even one block from it would corrupt the DRAs. We ask bitcoind via
    // `getblockheader <maxHashHex>` — if the returned `confirmations` is ≥ 0 the hash
    // is still in the canonical chain; if -1 it was orphaned. On reorg we emit
    // `finished(false, ...)` and the Controller falls back to traditional Phase C.
    //
    // The check is skipped only when `maxHeightHash` is empty. That happens in unit
    // tests that write `buildPhaseATestFrame` payloads (12 bytes, no block hash) —
    // preserving the test harness's ability to run without a real chain to check
    // against. Real Phase A frames always carry a 32-byte hash.
    QByteArray maxHashHex;
    if (psum.maxHeightHash.size() == 32) {
        // Hash was captured in big-endian display form (Phase A stores via
        // `BTC::Hash2ByteArrayRev`). bitcoin-core's `getblockheader` accepts that
        // form directly when passed as a hex string.
        maxHashHex = psum.maxHeightHash.toHex();
    } else if (!psum.maxHeightHash.isEmpty()) {
        Warning() << "[C-HistoryIndexBuild] unexpected maxHeightHash size "
                  << psum.maxHeightHash.size() << " — skipping reorg pre-flight check";
    }

    submitReorgCheck(maxHashHex, psum.maxHeight);
    return true;
}

void FastHistoryIndexBuilder::submitReorgCheck(const QByteArray &maxHashHex, uint32_t maxHeight)
{
    if (maxHashHex.isEmpty()) {
        // Legacy/test path: no hash to verify. Proceed straight to the main scan, which
        // matches pre-reorg-check behavior for unit tests with test-only frames.
        Log() << "[C-HistoryIndexBuild] main scan starting [" << startHeight << ", " << endHeight
              << "] with " << inFlightDepth << " in-flight RPC chain(s)";
        pumpFetches();
        return;
    }

    Log() << "[C-HistoryIndexBuild] reorg pre-flight: verifying Phase A maxHeight=" << maxHeight
          << " hash " << maxHashHex << " is still in bitcoind's canonical chain ...";

    auto onSuccess = [this, maxHeight, maxHashHex](const RPC::Message &resp) {
        if (cancelled || done) return;
        const QVariantMap m = resp.result().toMap();
        bool ok = false;
        const auto confirmations = m.value(QStringLiteral("confirmations")).toLongLong(&ok);
        if (!ok) {
            finishWithError(QStringLiteral("reorg pre-flight: bitcoind returned unparseable 'confirmations' "
                                           "on getblockheader(%1); cannot validate Phase A snapshot freshness")
                                .arg(QString::fromLatin1(maxHashHex)));
            return;
        }
        if (confirmations < 0) {
            // Hash is known to bitcoind but not in the main chain — classic reorg signature.
            finishWithError(QStringLiteral("reorg detected: Phase A maxHeight=%1 hash %2 was orphaned "
                                           "(confirmations=%3). The `.paseg` prefix-sum is stale; "
                                           "falling back to traditional Phase C replay")
                                .arg(maxHeight)
                                .arg(QString::fromLatin1(maxHashHex))
                                .arg(confirmations));
            return;
        }
        Log() << "[C-HistoryIndexBuild] reorg pre-flight OK (" << confirmations
              << " confirmations); main scan starting [" << startHeight << ", " << endHeight
              << "] with " << inFlightDepth << " in-flight RPC chain(s)";
        pumpFetches();
    };
    auto onError = [this, maxHashHex](const RPC::Message &resp) {
        if (cancelled || done) return;
        // Errors on getblockheader for a known-captured hash usually mean the hash is not
        // known to bitcoind at all — either a hard reorg that pruned the orphan, or a
        // bitcoind swap under us. Either way we can't safely proceed with this snapshot.
        finishWithError(QStringLiteral("reorg pre-flight: getblockheader(%1) returned error: %2 "
                                       "— treating as reorg, falling back to traditional Phase C replay")
                            .arg(QString::fromLatin1(maxHashHex))
                            .arg(resp.errorMessage()));
    };
    auto onFail = [this, maxHashHex](const RPC::Message::Id &, const QString &msg) {
        if (cancelled || done) return;
        finishWithError(QStringLiteral("reorg pre-flight: getblockheader(%1) transport failure: %2")
                            .arg(QString::fromLatin1(maxHashHex))
                            .arg(msg));
    };
    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockheader"),
                         QVariantList{QString::fromLatin1(maxHashHex), true /* verbose */},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::pumpFetches()
{
    if (cancelled || done) return;
    while (inFlightCount < inFlightDepth && nextFetchHeight <= endHeight) {
        fireFetchForHeight(nextFetchHeight);
        ++nextFetchHeight;
        ++inFlightCount;
    }
    // Edge case: we've drained all completed blocks AND nothing is in flight AND nothing left
    // to fetch → we're done. This path covers the case where endHeight < startHeight (empty
    // range) which should have been caught earlier, but also the final write of the last block.
    if (inFlightCount == 0 && nextFetchHeight > endHeight && nextWriteHeight > endHeight) {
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
    }
}

void FastHistoryIndexBuilder::fireFetchForHeight(uint32_t height)
{
    auto onSuccess = [this, height](const RPC::Message &resp) {
        if (cancelled || done) return;
        const QByteArray hashHex = resp.result().toByteArray();
        onBlockhashResult(height, hashHex);
    };
    auto onError = [this, height](const RPC::Message &resp) {
        if (cancelled || done) return;
        onRpcFailure(height, QStringLiteral("getblockhash"), resp.errorMessage());
    };
    auto onFail = [this, height](const RPC::Message::Id &, const QString &msg) {
        if (cancelled || done) return;
        onRpcFailure(height, QStringLiteral("getblockhash"), msg);
    };
    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockhash"),
                         QVariantList{qulonglong(height)},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::onBlockhashResult(uint32_t height, const QByteArray &hashHex)
{
    if (cancelled || done) return;
    auto onSuccess = [this, height](const RPC::Message &resp) {
        if (cancelled || done) return;
        onBlockResult(height, resp.result().toMap());
    };
    auto onError = [this, height](const RPC::Message &resp) {
        if (cancelled || done) return;
        onRpcFailure(height, QStringLiteral("getblock v=3"), resp.errorMessage());
    };
    auto onFail = [this, height](const RPC::Message::Id &, const QString &msg) {
        if (cancelled || done) return;
        onRpcFailure(height, QStringLiteral("getblock v=3"), msg);
    };
    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblock"),
                         QVariantList{QString::fromLatin1(hashHex), qulonglong(3)},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::onBlockResult(uint32_t height, const QVariantMap &response)
{
    if (cancelled || done) return;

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

    // Parked completed block; drain any in-order prefix.
    completed.emplace(height, std::move(parsed));

    // This fetch is no longer in flight; we'll top up after draining.
    Q_ASSERT(inFlightCount > 0);
    --inFlightCount;

    QString err;
    if (!drainCompletedBlocks(&err)) {
        finishWithError(err);
        return;
    }

    // Continue pumping: every drain frees up potentially many slots (if we caught up to a
    // contiguous run), and the final-block path is handled inside pumpFetches() when there's
    // nothing left to do.
    pumpFetches();
}

bool FastHistoryIndexBuilder::drainCompletedBlocks(QString *errorOut)
{
    while (true) {
        auto it = completed.find(nextWriteHeight);
        if (it == completed.end()) break;  // next expected height not ready yet

        const uint32_t h = it->first;
        BlockScanner::ParsedBlock pb = std::move(it->second);
        completed.erase(it);

        if (h >= txNum0ByHeight.size()) {
            if (errorOut) *errorOut = QStringLiteral("block %1: out of range in prefix-sum map (map size %2)")
                                          .arg(h).arg(txNum0ByHeight.size());
            return false;
        }
        const quint64 txNum0 = txNum0ByHeight[h];

        QString applyErr;
        if (!storage->applyFastSyncBlock(h, txNum0, pb, *batch, &applyErr)) {
            if (errorOut) *errorOut = QStringLiteral("applyFastSyncBlock(%1) failed: %2").arg(h).arg(applyErr);
            return false;
        }

        bytesInBatch = static_cast<uint64_t>(batch->GetDataSize());
        ++blocksInBatch;
        ++nextWriteHeight;
        cumulativeTxsWritten += static_cast<quint64>(pb.txs.size());

        if (h % 1000u == 0u) {
            // Pull the block-time field out of the header BEFORE the batch commits (the header
            // is in-flight in *batch right now; storage->headerForHeight(h) would return nullopt
            // until commitBatch flushes). Time is at offset 68 of the 80-byte header.
            quint32 blockTimeUnix = 0u;
            if (pb.header.size() >= 80) {
                const auto *bytes = reinterpret_cast<const uint8_t *>(pb.header.constData());
                blockTimeUnix = bitcoin::ReadLE32(bytes + 68);
            }
            emit progress(h, endHeight - startHeight + 1u, cumulativeTxsWritten, blockTimeUnix);
        }

        if (blocksInBatch >= kBatchBlockThreshold || bytesInBatch >= kBatchByteThreshold) {
            QString commitErr;
            if (!commitBatch(&commitErr)) {
                if (errorOut) *errorOut = QStringLiteral("batch commit at block %1 failed: %2").arg(h).arg(commitErr);
                return false;
            }
        }
    }
    return true;
}

void FastHistoryIndexBuilder::onRpcFailure(uint32_t height, const QString &where, const QString &err)
{
    finishWithError(QStringLiteral("%1 at block %2 failed: %3").arg(where).arg(height).arg(err));
}

bool FastHistoryIndexBuilder::commitBatch(QString *errorOut)
{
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
    if (done) return;
    done = true;
    Log() << "[C-HistoryIndexBuild] complete: " << (endHeight - startHeight + 1u) << " blocks indexed";
    emit finished(true, QString());
}

void FastHistoryIndexBuilder::finishWithError(const QString &err)
{
    if (done || cancelled) return;
    cancelled = true;
    done = true;
    Warning() << "[C-HistoryIndexBuild] aborted: " << err;
    emit finished(false, err);
}
