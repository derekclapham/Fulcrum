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
#include "PhaseADerived.h"
#include "PhaseASegmentReader.h"
#include "PhaseCProgressManifest.h"
#include "Storage.h"
#include "Util.h"

#include "bitcoin/crypto/common.h"  // ReadLE32 — extracting block time field from header

#include <rocksdb/write_batch.h>

#include <QByteArray>
#include <QDateTime>
#include <QRandomGenerator>
#include <QTimer>
#include <QVariantList>
#include <QVariantMap>

#include <QFileInfo>

#include <algorithm>
#include <utility>

FastHistoryIndexBuilder::FastHistoryIndexBuilder(BitcoinDMgr *bdmgr_,
                                                 Storage *storage_,
                                                 QString segmentDir_,
                                                 uint32_t startHeight_,
                                                 uint32_t endHeight_,
                                                 unsigned inFlightDepth_,
                                                 std::map<uint32_t, uint32_t> supplementalNTx_,
                                                 QByteArray snapshotBaseHash_,
                                                 QObject *parent)
    : QObject(parent),
      bdmgr(bdmgr_),
      storage(storage_),
      segmentDir(std::move(segmentDir_)),
      startHeight(startHeight_),
      endHeight(endHeight_),
      inFlightDepth(inFlightDepth_ > 0 ? inFlightDepth_ : kDefaultInFlightDepth),
      supplementalNTx(std::move(supplementalNTx_)),
      snapshotBaseHashAtEndHeight(std::move(snapshotBaseHash_))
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

    // --- Pre-pass: obtain the (height → txNum0) prefix-sum + per-height hash
    //     tables. Fast path: load `phase_a_derived.bin` (written at PHASE_A_READY)
    //     which has the same data pre-computed. Slow path: scan `.paseg` segments
    //     if the derived artefact is missing or invalid (old-format datadir or
    //     a post-write corruption). The derived path saves minutes on mainnet
    //     and is also the only viable path once `cleanupAfterPhaseBReady` has
    //     deleted the segments.
    PhaseASegmentReader::PrefixSumResult psum;
    const Tic tPsum;
    const QString derivedPath = QFileInfo(segmentDir).absoluteDir().absoluteFilePath(
                                    QStringLiteral("phase_a_derived.bin"));
    bool loadedFromDerived = false;
    if (QFile::exists(derivedPath)) {
        PhaseADerived::DerivedData data;
        QString derivedErr;
        if (PhaseADerived::read(derivedPath, &data, &derivedErr)) {
            psum.txNum0ByHeight = std::move(data.txNum0ByHeight);
            psum.blockHashByHeight = std::move(data.blockHashByHeight);
            psum.maxHeight = data.endHeight;
            psum.totalTxCount = data.totalTxCount;
            psum.minHeight = 0;
            psum.hasGap = false;
            if (!psum.blockHashByHeight.empty())
                psum.maxHeightHash = psum.blockHashByHeight.back();
            loadedFromDerived = true;
            Log() << "[C-HistoryIndexBuild] loaded phase_a_derived.bin (end_height="
                  << psum.maxHeight << ", " << tPsum.msecStr() << " ms)";
        } else {
            Warning() << "[C-HistoryIndexBuild] phase_a_derived.bin present but unreadable ("
                      << derivedErr << ") — falling back to .paseg scan";
        }
    }
    if (!loadedFromDerived) {
        QString psumErr;
        Log() << "[C-HistoryIndexBuild] building (height → txNum0) prefix-sum from " << segmentDir;
        if (!PhaseASegmentReader::buildTxNum0PrefixSum(segmentDir, &psum, &psumErr)) {
            if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder: prefix-sum pre-pass failed: %1").arg(psumErr);
            return false;
        }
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
    // Stash per-height hashes for reorg recovery (used only on pre-flight failure).
    // Size will match `psum.maxHeight + 1` (pre-gap-fill); heights in the gap-fill
    // range (if any) have no captured hash and recovery will not operate on them.
    blockHashByHeight = std::move(psum.blockHashByHeight);
    // Remember Phase A's original end height BEFORE gap-fill extension. This bounds
    // what reorg recovery can search within the `.paseg`-captured range — but the
    // pre-flight itself now targets endHeight (the snapshot base), not Phase A max.
    originalPsumMaxHeight = psum.maxHeight;
    // Pre-flight hash selection:
    //   1. If the Controller supplied the snapshot base hash (authoritative from
    //      dumptxoutset's result at endHeight), use that. This is the common path for
    //      snapshot-based fast-sync, and it's exactly what we want to verify: "is the
    //      snapshot's base block still in the canonical chain?" With fastsync_tip_offset
    //      > 0, Phase A captures ABOVE endHeight and its tip is much more likely to get
    //      tip-reorged — but those reorgs don't affect Phase C's scope, so they should
    //      NOT trigger recovery.
    //   2. Otherwise (smoke-mode runs or callers that don't have a snapshot base hash),
    //      fall back to psum.maxHeightHash at Phase A's captured max. This is a no-harm
    //      default that preserves earlier behavior for paths that don't involve a
    //      dumptxoutset snapshot at all.
    expectedEndHash = snapshotBaseHashAtEndHeight.size() == 32 ? snapshotBaseHashAtEndHeight
                                                                : psum.maxHeightHash;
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
    // each captured height; if the hash at the Phase A end was orphaned by a chain
    // reorg between Phase A end and now, the prefix-sum for heights in the reorged
    // range is stale and writing those blocks from it would corrupt the DRAs.
    //
    // We ask bitcoind via `getblockheader <maxHashHex>` — if the returned
    // `confirmations` is ≥ 0 the hash is still in the canonical chain; if -1 it was
    // orphaned. On orphan we attempt Phase A tip catch-up recovery: binary-search
    // backwards for the deepest canonical ancestor, refetch canonical nTx+hash for
    // the reorged tail, patch the in-memory prefix-sum, and restart the main scan —
    // all without writing anything to the DRAs. If recovery exhausts its budget
    // (retry count or reorg depth), we finishWithError and the Controller falls
    // back to strict replay.
    //
    // The check is skipped only when `expectedEndHash` is empty. That happens in
    // unit tests that write `buildPhaseATestFrame` payloads (12 bytes, no block
    // hash) — preserving the test harness's ability to run without a real chain to
    // check against. Real Phase A frames always carry a 32-byte hash.
    QByteArray maxHashHex;
    if (expectedEndHash.size() == 32) {
        // Hash was captured in big-endian display form (Phase A stores via
        // `BTC::Hash2ByteArrayRev`). bitcoin-core's `getblockheader` accepts that
        // form directly when passed as a hex string.
        maxHashHex = expectedEndHash.toHex();
    } else if (!expectedEndHash.isEmpty()) {
        Warning() << "[C-HistoryIndexBuild] unexpected expectedEndHash size "
                  << expectedEndHash.size() << " — skipping reorg pre-flight check";
    }

    // Pre-flight targets endHeight (the snapshot base or the overall fast-sync target), not
    // Phase A's max. See comment on expectedEndHash above for why this matters with
    // fastsync_tip_offset.
    submitReorgCheck(maxHashHex, endHeight);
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

    Log() << "[C-HistoryIndexBuild] reorg pre-flight: verifying endHeight=" << maxHeight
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
            // Attempt Phase A tip catch-up recovery. If recovery succeeds we resume the
            // main scan with a patched prefix-sum; if it exhausts its budget we fall back
            // to strict replay via the normal finished(false, ...) path.
            beginReorgRecovery(maxHashHex, confirmations);
            return;
        }
        Log() << "[C-HistoryIndexBuild] reorg pre-flight OK (" << confirmations
              << " confirmations); main scan starting [" << startHeight << ", " << endHeight
              << "] with " << inFlightDepth << " in-flight RPC chain(s)";
        pumpFetches();
    };
    auto onError = [this, maxHashHex](const RPC::Message &resp) {
        if (cancelled || done) return;
        // Errors on getblockheader for a known-captured hash usually mean bitcoind doesn't
        // know the hash at all (not in main chain AND not in its orphan cache) — typically
        // a deep reorg that pruned the orphan, or a bitcoind swap under us. Either way we
        // can't do tip catch-up recovery since we don't have confirmations < 0 to anchor
        // the split search — fall back to strict.
        finishWithError(QStringLiteral("reorg pre-flight: getblockheader(%1) returned error: %2 "
                                       "— treating as deep reorg / chain swap, falling back to "
                                       "traditional Phase C replay")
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

// ---------------------------------------------------------------------------
// Reorg recovery (Phase A tip catch-up) — see FastHistoryIndexBuilder.h for the
// state-machine overview.
// ---------------------------------------------------------------------------

void FastHistoryIndexBuilder::beginReorgRecovery(const QByteArray &rejectedHashHex,
                                                 long long rejectedConfirmations)
{
    if (cancelled || done) return;

    if (reorgRecoveryAttempts >= kMaxReorgRecoveryAttempts) {
        // Already tried once this run. A second attempt usually means the chain is
        // actively thrashing — strict fallback is the right call.
        finishWithError(QStringLiteral("reorg detected at endHeight=%1 hash %2 (confirmations=%3); "
                                       "recovery already attempted %4 time(s) this run, not retrying. "
                                       "Falling back to traditional Phase C replay")
                            .arg(endHeight)
                            .arg(QString::fromLatin1(rejectedHashHex))
                            .arg(rejectedConfirmations)
                            .arg(reorgRecoveryAttempts));
        return;
    }

    if (blockHashByHeight.empty() || originalPsumMaxHeight == 0) {
        // Can't search for a split without per-height hashes (this never happens for
        // real Phase A frames; the branch exists only so we fail safe rather than
        // crash if some future refactor forgets to populate blockHashByHeight).
        finishWithError(QStringLiteral("reorg detected at endHeight=%1 hash %2 but per-height hash "
                                       "table is missing — cannot attempt recovery, falling back to strict")
                            .arg(endHeight)
                            .arg(QString::fromLatin1(rejectedHashHex)));
        return;
    }

    // Recovery operates within the intersection of what we can probe (Phase A's captured
    // hash range) and what we need to fix (Phase C scope = [0, endHeight]). Typically
    // endHeight ≤ originalPsumMaxHeight and the intersection is just [0, endHeight]. With
    // gap-fill (endHeight > originalPsumMaxHeight), recovery CAN'T help if the orphan is
    // in the gap range — we have no captured hashes there and supplementalNTx was already
    // baked into the prefix sum. Fail fast so crash-wipe handles it.
    if (endHeight > originalPsumMaxHeight) {
        finishWithError(QStringLiteral("reorg detected at endHeight=%1 (snapshot base) which is ABOVE "
                                       "Phase A max=%2 — the orphan is in the supplementalNTx gap-fill "
                                       "range and we have no captured hashes there to search. Falling "
                                       "back to crash-wipe for a fresh pipeline")
                            .arg(endHeight).arg(originalPsumMaxHeight));
        return;
    }

    ++reorgRecoveryAttempts;
    reorgRecoveryActive = true;
    canonicalNTx.clear();
    canonicalHashByHeight.clear();
    reorgSplitHeight = 0;
    reorgCaptureNextHeight = 0;
    reorgCaptureInFlightCount = 0;

    Warning() << "[C-HistoryIndexBuild] reorg detected at endHeight="
              << endHeight << " hash " << rejectedHashHex
              << " (confirmations=" << rejectedConfirmations
              << "). Attempting Phase A tip catch-up recovery (attempt "
              << reorgRecoveryAttempts << " of " << kMaxReorgRecoveryAttempts
              << ", depth cap=" << kReorgRecoveryDepthCap << " blocks, search range [0, "
              << endHeight << "]).";

    // Start probing one height below endHeight. Typical reorgs are 1–6 deep so linear
    // backward scan is cheap; we cap at kReorgRecoveryDepthCap to avoid hammering
    // bitcoind on a chain-swap scenario.
    if (endHeight == 0) {
        finishWithError(QStringLiteral("reorg recovery: endHeight=0, nothing below to search"));
        return;
    }
    searchReorgSplit(endHeight - 1u);
}

void FastHistoryIndexBuilder::searchReorgSplit(uint32_t candidate)
{
    if (cancelled || done) return;

    // Depth cap: if we've probed more than kReorgRecoveryDepthCap heights without
    // finding a canonical ancestor, this is almost certainly a chain swap rather
    // than a natural reorg. Strict replay will sort it out.
    const uint32_t depthProbed = endHeight - candidate;
    if (depthProbed > kReorgRecoveryDepthCap) {
        finishWithError(QStringLiteral("reorg recovery: depth cap reached (probed %1 heights down "
                                       "from %2 without finding a canonical ancestor). Falling back "
                                       "to traditional Phase C replay")
                            .arg(depthProbed)
                            .arg(endHeight));
        return;
    }

    if (candidate >= blockHashByHeight.size()) {
        finishWithError(QStringLiteral("reorg recovery: candidate height %1 out of range "
                                       "(blockHashByHeight.size()=%2)")
                            .arg(candidate).arg(blockHashByHeight.size()));
        return;
    }
    const QByteArray &candHash = blockHashByHeight[candidate];
    if (candHash.size() != 32) {
        // Gap in .paseg coverage at this height — can't probe it, skip one deeper.
        if (candidate == 0) {
            finishWithError(QStringLiteral("reorg recovery: walked all the way to height 0 without "
                                           "finding a probeable captured hash — .paseg coverage appears "
                                           "incomplete"));
            return;
        }
        searchReorgSplit(candidate - 1u);
        return;
    }
    const QByteArray candHashHex = candHash.toHex();

    auto onSuccess = [this, candidate, candHashHex](const RPC::Message &resp) {
        if (cancelled || done) return;
        const QVariantMap m = resp.result().toMap();
        bool ok = false;
        const auto confirmations = m.value(QStringLiteral("confirmations")).toLongLong(&ok);
        if (!ok) {
            finishWithError(QStringLiteral("reorg recovery: unparseable 'confirmations' on "
                                           "getblockheader(%1) at height %2")
                                .arg(QString::fromLatin1(candHashHex)).arg(candidate));
            return;
        }
        if (confirmations >= 0) {
            // Found the deepest canonical ancestor. The split is right here — everything
            // ABOVE `candidate` is reorged and needs refetching from bitcoind.
            reorgSplitHeight = candidate;
            Log() << "[C-HistoryIndexBuild] reorg split found at height " << candidate
                  << " (hash " << candHashHex << " still canonical, "
                  << confirmations << " confirmations). Reorged tail: ("
                  << candidate << ", " << endHeight << "] = "
                  << (endHeight - candidate) << " block(s).";
            startCanonicalCapture(candidate);
            return;
        }
        // Still orphaned. Walk deeper.
        if (candidate == 0) {
            finishWithError(QStringLiteral("reorg recovery: walked back to height 0 without finding "
                                           "a canonical ancestor. Chain swap suspected, falling back"));
            return;
        }
        searchReorgSplit(candidate - 1u);
    };
    auto onError = [this, candidate, candHashHex](const RPC::Message &resp) {
        if (cancelled || done) return;
        // getblockheader failed for this captured hash — bitcoind doesn't know the
        // block at all. That's consistent with an orphan that's been pruned from
        // bitcoind's block index. Treat as "still orphan" and keep walking.
        Log() << "[C-HistoryIndexBuild] reorg split search: getblockheader(" << candHashHex
              << ") at height " << candidate << " returned error: " << resp.errorMessage()
              << " — treating as orphan, probing one deeper";
        if (candidate == 0) {
            finishWithError(QStringLiteral("reorg recovery: walked back to height 0, bitcoind "
                                           "rejects all captured hashes — chain swap, falling back"));
            return;
        }
        searchReorgSplit(candidate - 1u);
    };
    auto onFail = [this, candidate](const RPC::Message::Id &, const QString &msg) {
        if (cancelled || done) return;
        finishWithError(QStringLiteral("reorg recovery: getblockheader transport failure at "
                                       "height %1: %2 — cannot continue recovery, falling back")
                            .arg(candidate).arg(msg));
    };
    bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockheader"),
                         QVariantList{QString::fromLatin1(candHashHex), true /* verbose */},
                         onSuccess, onError, onFail);
}

void FastHistoryIndexBuilder::startCanonicalCapture(uint32_t splitH)
{
    if (cancelled || done) return;
    // Invariant: everything in (splitH, endHeight] needs a fresh canonical (hash, nTx).
    // endHeight is bounded above by originalPsumMaxHeight in the beginReorgRecovery
    // gate, so this range is fully within Phase A's captured scope. Fire a small
    // in-flight window of getblockhash+getblock RPC pairs.
    reorgCaptureNextHeight = splitH + 1u;
    reorgCaptureInFlightCount = 0;
    Log() << "[C-HistoryIndexBuild] reorg recovery: capturing canonical (hash, nTx) for heights ["
          << reorgCaptureNextHeight << ", " << endHeight << "] ...";
    pumpReorgCapture();
}

void FastHistoryIndexBuilder::pumpReorgCapture()
{
    if (cancelled || done) return;
    // Dispatch RPC pairs up to the configured in-flight cap. Each pair is a
    // getblockhash(h) → getblock(hash, 1) chain — verbosity=1 returns the tx array
    // without full tx data, which is plenty for our `nTx = result["tx"].size()`
    // extraction and cheaper than verbosity=3.
    while (reorgCaptureInFlightCount < kReorgCaptureInFlight
           && reorgCaptureNextHeight <= endHeight) {
        const uint32_t h = reorgCaptureNextHeight++;
        ++reorgCaptureInFlightCount;

        auto onHashSuccess = [this, h](const RPC::Message &resp) {
            if (cancelled || done) return;
            const QByteArray hashHex = resp.result().toByteArray();
            if (hashHex.size() != 64) {
                finishWithError(QStringLiteral("reorg recovery: getblockhash(%1) returned unexpected "
                                               "hash length %2 (expected 64 hex chars)")
                                    .arg(h).arg(hashHex.size()));
                return;
            }

            auto onBlockSuccess = [this, h, hashHex](const RPC::Message &resp2) {
                if (cancelled || done) return;
                const QVariantMap m = resp2.result().toMap();
                const QVariantList txs = m.value(QStringLiteral("tx")).toList();
                if (txs.isEmpty()) {
                    finishWithError(QStringLiteral("reorg recovery: getblock(%1) at height %2 returned "
                                                   "empty tx array — likely bitcoind returned verbosity=0 "
                                                   "or the block is malformed")
                                        .arg(QString::fromLatin1(hashHex)).arg(h));
                    return;
                }
                canonicalNTx[h] = uint32_t(txs.size());
                // Convert the hex hash back to 32 raw big-endian-display bytes for
                // consistent storage with blockHashByHeight.
                canonicalHashByHeight[h] = QByteArray::fromHex(hashHex);

                Q_ASSERT(reorgCaptureInFlightCount > 0);
                --reorgCaptureInFlightCount;
                if (reorgCaptureNextHeight > endHeight && reorgCaptureInFlightCount == 0) {
                    applyPrefixSumPatch();
                    return;
                }
                pumpReorgCapture();
            };
            auto onBlockError = [this, h, hashHex](const RPC::Message &resp2) {
                if (cancelled || done) return;
                finishWithError(QStringLiteral("reorg recovery: getblock(%1) at height %2 failed: %3")
                                    .arg(QString::fromLatin1(hashHex)).arg(h).arg(resp2.errorMessage()));
            };
            auto onBlockFail = [this, h](const RPC::Message::Id &, const QString &msg) {
                if (cancelled || done) return;
                finishWithError(QStringLiteral("reorg recovery: getblock at height %1 transport "
                                               "failure: %2").arg(h).arg(msg));
            };
            bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblock"),
                                 QVariantList{QString::fromLatin1(hashHex), qulonglong(1)},
                                 onBlockSuccess, onBlockError, onBlockFail);
        };
        auto onHashError = [this, h](const RPC::Message &resp) {
            if (cancelled || done) return;
            finishWithError(QStringLiteral("reorg recovery: getblockhash(%1) failed: %2")
                                .arg(h).arg(resp.errorMessage()));
        };
        auto onHashFail = [this, h](const RPC::Message::Id &, const QString &msg) {
            if (cancelled || done) return;
            finishWithError(QStringLiteral("reorg recovery: getblockhash(%1) transport failure: %2")
                                .arg(h).arg(msg));
        };
        bdmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockhash"),
                             QVariantList{qulonglong(h)},
                             onHashSuccess, onHashError, onHashFail);
    }
}

void FastHistoryIndexBuilder::applyPrefixSumPatch()
{
    if (cancelled || done) return;

    // Sanity: we expect canonical data for every height in (reorgSplitHeight, endHeight].
    const uint32_t expectedCount = endHeight - reorgSplitHeight;
    if (canonicalNTx.size() != expectedCount || canonicalHashByHeight.size() != expectedCount) {
        finishWithError(QStringLiteral("reorg recovery: canonical capture incomplete — expected %1 "
                                       "entries, got nTx=%2, hash=%3")
                            .arg(expectedCount)
                            .arg(canonicalNTx.size())
                            .arg(canonicalHashByHeight.size()));
        return;
    }

    // Rewrite `txNum0ByHeight[splitH+2 .. endHeight]` from the patched nTx. Each slot's
    // value is cumulative nTx across [0, h) i.e. sum of nTx at all heights below h.
    // Slot `[splitH+1]` is already correct because the split height is canonical, so
    // nTx[0..splitH] are unchanged. Subsequent slots must be rebuilt.
    //
    // Recovery's scope is bounded above by `endHeight` (enforced by the
    // `beginReorgRecovery` gate that fails when endHeight > originalPsumMaxHeight). So
    // height `h`'s nTx comes from `canonicalNTx[h]` for every h in the loop — the
    // supplementalNTx gap-fill case is ruled out earlier.
    if (reorgSplitHeight + 1u >= txNum0ByHeight.size()) {
        finishWithError(QStringLiteral("reorg recovery: split height %1 out of range "
                                       "(txNum0ByHeight size %2)")
                            .arg(reorgSplitHeight).arg(txNum0ByHeight.size()));
        return;
    }
    quint64 running = txNum0ByHeight[reorgSplitHeight + 1u];  // cumulative [0..splitH]
    for (uint32_t h = reorgSplitHeight + 1u; h <= endHeight; ++h) {
        auto it = canonicalNTx.find(h);
        if (it == canonicalNTx.end()) {
            finishWithError(QStringLiteral("reorg recovery: canonicalNTx missing entry for height %1")
                                .arg(h));
            return;
        }
        running += quint64(it->second);
        // `running` at this point = cumulative [0..h], which is exactly the value that
        // belongs at slot [h+1]. Write only if the slot exists — when h == endHeight,
        // slot [endHeight+1] is past the vector end and we intentionally don't extend.
        if (h + 1u < txNum0ByHeight.size()) {
            txNum0ByHeight[h + 1u] = running;
        }
    }
    // Also mirror the patched hashes into the in-memory `blockHashByHeight` so a
    // (defensive) second recovery pass has correct data to re-search against.
    for (const auto &kv : canonicalHashByHeight) {
        if (kv.first < blockHashByHeight.size())
            blockHashByHeight[kv.first] = kv.second;
    }
    // Update expectedEndHash to the new canonical hash at endHeight. Not strictly
    // required since we don't re-run the pre-flight here, but keeps state consistent.
    expectedEndHash = canonicalHashByHeight.at(endHeight);

    const uint32_t patchedBlocks = endHeight - reorgSplitHeight;
    Log() << "[C-HistoryIndexBuild] reorg recovery: prefix-sum patched for " << patchedBlocks
          << " block(s) in range (" << reorgSplitHeight << ", " << endHeight
          << "]. New canonical Phase A tip hash: " << expectedEndHash.toHex()
          << ". Main scan starting [" << startHeight << ", " << endHeight
          << "] with " << inFlightDepth << " in-flight RPC chain(s).";

    reorgRecoveryActive = false;
    pumpFetches();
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

    // Free this height's transient-retry budget tracking now that it's safely
    // landed. The global counter (`totalRpcRetries`) is intentionally NOT reset
    // — it tracks lifetime retries so a slow node can't trickle-retry forever.
    rpcRetriesPerHeight.erase(height);

    // This fetch is no longer in flight; we'll top up after draining.
    Q_ASSERT(inFlightCount > 0);
    --inFlightCount;

    QString err;
    if (!drainCompletedBlocks(&err)) {
        finishWithError(err);
        return;
    }

    // Periodic durable checkpoint so a hard crash mid-Phase-C can resume from
    // the last completed height rather than re-running from the snapshot base.
    // No-op when checkpointing is not configured or when neither cadence has
    // fired since the last checkpoint.
    maybeCheckpoint();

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
            // totalBlocks = endHeight + 1 (absolute target). See progress signal docs:
            // using the absolute target ensures the percent display is consistent across
            // fresh-run and resume-run, and stays in [0, 100%] in both cases.
            emit progress(h, endHeight + 1u, cumulativeTxsWritten, blockTimeUnix);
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

bool FastHistoryIndexBuilder::isTransientRpcError(const QString &err) const
{
    // Treat as transient anything that signals "bitcoind is alive but momentarily
    // unable to answer this request". The big two we see in practice:
    //   - "bitcoind request timed out" — emitted by BitcoinDMgr's
    //     requestTimeoutChecker when no response arrives within the per-request
    //     deadline. Common during compaction churn or post-IBD peer reshuffle.
    //   - "transport failure" / connection-related strings — emitted on socket
    //     resets and dropped connections during normal HTTP keep-alive cycling.
    // Substantive RPC errors (block not found, parse error, RPC -32xxx) are
    // caller bugs or true reorgs; retrying won't help and would mask them.
    return err.contains(QStringLiteral("timed out"), Qt::CaseInsensitive)
        || err.contains(QStringLiteral("transport failure"), Qt::CaseInsensitive)
        || err.contains(QStringLiteral("connection"), Qt::CaseInsensitive);
}

void FastHistoryIndexBuilder::scheduleRpcRetry(uint32_t height, const QString &where, unsigned attemptNumber)
{
    // Exponential backoff: 2 s, 4 s, 8 s, 16 s, 32 s, capped at kMaxRpcRetryDelayMs.
    int baseMs = kInitialRpcRetryDelayMs;
    for (unsigned i = 1; i < attemptNumber && baseMs < kMaxRpcRetryDelayMs; ++i)
        baseMs = std::min(baseMs * 2, kMaxRpcRetryDelayMs);
    // ±25 % jitter so concurrent in-flight retries don't synchronise into bursts.
    const int jitterRange = std::max(1, baseMs / 4);
    const int jitter = QRandomGenerator::global()->bounded(2 * jitterRange + 1) - jitterRange;
    const int delayMs = std::max(0, baseMs + jitter);

    Warning() << "[C-HistoryIndexBuild] transient " << where << " at block " << height
              << " (attempt " << attemptNumber << "/" << kMaxRpcRetriesPerHeight
              << ", " << totalRpcRetries << "/" << kMaxTotalRpcRetries << " global): "
              << "retrying in " << delayMs << " ms";

    // QTimer::singleShot with `this` as receiver auto-disconnects if `this` is
    // destroyed mid-wait, so the lambda is safe even if the builder gets killed.
    QTimer::singleShot(delayMs, this, [this, height]() {
        if (cancelled || done) return;
        // Restart the chain from getblockhash. RPCs are cheap and exceptional,
        // simpler to re-fire the whole chain than to track which step failed.
        // Note: this means we count one transient retry per failed CHAIN, not
        // per failed RPC — fine, because each chain has a single failure point
        // in practice.
        fireFetchForHeight(height);
    });
}

void FastHistoryIndexBuilder::onRpcFailure(uint32_t height, const QString &where, const QString &err)
{
    if (cancelled || done) return;

    if (isTransientRpcError(err)) {
        const unsigned attempt = ++rpcRetriesPerHeight[height];
        if (attempt <= kMaxRpcRetriesPerHeight && totalRpcRetries < kMaxTotalRpcRetries) {
            ++totalRpcRetries;
            scheduleRpcRetry(height, where, attempt);
            return;
        }
        // Budget exhausted. Surface a descriptive abort so operators see WHY
        // we gave up (versus a single-shot timeout that hides retry context).
        finishWithError(QStringLiteral("%1 at block %2 failed: %3 "
                                       "(transient retry budget exhausted: %4 attempts at this height, "
                                       "%5/%6 global retries)")
                            .arg(where).arg(height).arg(err)
                            .arg(attempt).arg(totalRpcRetries).arg(kMaxTotalRpcRetries));
        return;
    }

    // Non-transient errors abort immediately — the existing crash-wipe / strict
    // fallback paths are the right behaviour for genuine RPC-level problems.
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

void FastHistoryIndexBuilder::setCheckpointSettings(CheckpointSettings settings)
{
    checkpointSettings = std::move(settings);
    // Reset the running cadence trackers to "now" so the first checkpoint
    // fires after a full interval rather than immediately on the first block.
    lastCheckpointHeight = startHeight;
    lastCheckpointMsecs = QDateTime::currentMSecsSinceEpoch();
}

void FastHistoryIndexBuilder::maybeCheckpoint()
{
    if (cancelled || done) return;
    if (!checkpointSettings || checkpointSettings->manifestPath.isEmpty()) return;
    if (nextWriteHeight == 0) return; // nothing has been written yet

    const quint32 lastWritten = nextWriteHeight - 1u;
    bool dueByBlocks = false;
    if (checkpointSettings->blockInterval > 0) {
        // Use signed delta so we don't wrap on the first iteration when
        // lastCheckpointHeight == startHeight == 0 == lastWritten + 1.
        const quint64 delta = quint64(lastWritten) >= quint64(lastCheckpointHeight)
                                  ? quint64(lastWritten) - quint64(lastCheckpointHeight)
                                  : 0u;
        dueByBlocks = delta >= checkpointSettings->blockInterval;
    }
    bool dueByTime = false;
    const qint64 nowMsecs = QDateTime::currentMSecsSinceEpoch();
    if (checkpointSettings->timeSecs > 0) {
        const qint64 elapsedMs = nowMsecs - lastCheckpointMsecs;
        dueByTime = elapsedMs >= qint64(checkpointSettings->timeSecs) * 1000;
    }
    if (!dueByBlocks && !dueByTime) return;

    QString err;
    if (!writeCheckpointNow(&err)) {
        // Non-fatal — just log + try again next cadence tick. Reset the
        // timestamp so we don't spin retrying on the same failing path
        // every drain.
        Warning() << "[C-HistoryIndexBuild] checkpoint write failed at h=" << lastWritten
                  << ": " << err << " (non-fatal; will retry next interval)";
        lastCheckpointMsecs = nowMsecs;
        return;
    }
    lastCheckpointHeight = lastWritten;
    lastCheckpointMsecs = nowMsecs;
}

bool FastHistoryIndexBuilder::writeCheckpointNow(QString *errorOut)
{
    if (!checkpointSettings || checkpointSettings->manifestPath.isEmpty()) {
        if (errorOut) *errorOut = QStringLiteral("checkpointing not configured");
        return false;
    }
    if (nextWriteHeight == 0) {
        if (errorOut) *errorOut = QStringLiteral("nothing written yet — refusing to checkpoint at height 0");
        return false;
    }
    const quint32 lastCompletedHeight = nextWriteHeight - 1u;

    // The canonical hash at lastCompletedHeight comes from blockHashByHeight,
    // which was either loaded from phase_a_derived.bin / .paseg AND/OR patched
    // by applyPrefixSumPatch on shallow reorg recovery — either way, post-pre-
    // flight it is the canonical hash.
    if (lastCompletedHeight >= blockHashByHeight.size() || blockHashByHeight[lastCompletedHeight].size() != 32) {
        if (errorOut) *errorOut = QStringLiteral("blockHashByHeight has no entry for height %1").arg(lastCompletedHeight);
        return false;
    }
    const QByteArray lastHashHex = blockHashByHeight[lastCompletedHeight].toHex();

    // 0. Commit any in-flight WriteBatch BEFORE recording the manifest
    //    height. Heights are added to the in-memory batch by drainCompleted-
    //    Blocks but only become durable when commitBatch is called (which
    //    fires when the batch hits kBatchBlockThreshold=100 blocks or
    //    kBatchByteThreshold=32 MiB). Without this commit, `nextWriteHeight`
    //    can be ahead of the actual durable headersDRA tail by up to
    //    99 blocks. The resume path's applyFastSyncBlock would then see
    //    "headersDRA expects next height N, got N+90" and abort the
    //    rebuild — even though all the data is recoverable, the headersDRA
    //    invariant doesn't tolerate skipped heights.
    if (blocksInBatch > 0) {
        QString commitErr;
        if (!commitBatch(&commitErr)) {
            if (errorOut) *errorOut = QStringLiteral("commitBatch (pre-checkpoint flush): %1").arg(commitErr);
            return false;
        }
    }

    // 1. Flush hot CFs so the writes for this height are durable on disk
    //    before the manifest references them. Without this, a power loss
    //    between manifest commit and the next memtable flush would leave
    //    the manifest pointing at heights whose data isn't actually in
    //    SST files yet (RocksDB's WAL would still recover them on restart,
    //    but we'd rather pay the small flush cost up-front than rely on
    //    WAL replay across kill events).
    if (storage) {
        QString flushErr;
        if (!storage->flushHotFastSyncCFs(&flushErr)) {
            if (errorOut) *errorOut = QStringLiteral("flushHotFastSyncCFs: %1").arg(flushErr);
            return false;
        }
    }

    PhaseCProgressManifest::Data data;
    data.fastSyncRunId = checkpointSettings->runId;
    data.snapshotBaseHeight = checkpointSettings->snapshotBaseHeight;
    data.snapshotBaseHashHex = checkpointSettings->snapshotBaseHashHex;
    data.startHeight = startHeight;
    data.lastCompletedHeight = lastCompletedHeight;
    data.lastCompletedBlockHashHex = lastHashHex;
    data.cumulativeTxsWritten = cumulativeTxsWritten;
    data.lastTxNumAssigned = lastCompletedHeight < txNum0ByHeight.size()
                                 ? txNum0ByHeight[lastCompletedHeight]
                                 : 0u;
    data.checkpointedAtUnix = quint64(QDateTime::currentSecsSinceEpoch());
    data.inFlightDepth = inFlightDepth;
    data.rocksdbOptsVersion = 1; // bump in lockstep with Storage::enableFastSyncWriteMode changes

    QString writeErr;
    if (!PhaseCProgressManifest::write(checkpointSettings->manifestPath, data, &writeErr)) {
        if (errorOut) *errorOut = QStringLiteral("manifest write: %1").arg(writeErr);
        return false;
    }

    // 2. Update the meta-CF sidecar to mode=resumable. Only do this AFTER the
    //    manifest is durably renamed into place — the sidecar promises that a
    //    valid manifest exists.
    if (storage) {
        Storage::FastSyncSidecar sc;
        sc.mode = Storage::FastSyncSidecarMode::Resumable;
        sc.runId = checkpointSettings->runId;
        sc.minFulcrumSchema = 1;
        QString scErr;
        if (!storage->writeFastSyncSidecar(sc, &scErr)) {
            if (errorOut) *errorOut = QStringLiteral("sidecar write: %1").arg(scErr);
            return false;
        }
    }

    Log() << "[C-HistoryIndexBuild] checkpoint: h=" << lastCompletedHeight
          << ", txNum=" << data.lastTxNumAssigned
          << ", run_id=" << data.fastSyncRunId;
    return true;
}
