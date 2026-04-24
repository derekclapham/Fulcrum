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
#include <QString>

#include <cstdint>
#include <functional>
#include <optional>
#include <vector>

/// Minimal reader for Phase A segment files (`segment-NNNNNN.paseg`) that extracts
/// only the fields PhaseC-HistoryIndexBuild needs — specifically (height, nTx) per frame — and skips
/// the rest of the per-frame payload without parsing it.
///
/// Why minimal: the snapshot fast-sync pipeline (see enhancements/01-snapshot-fast-sync-spec.md)
/// needs a (height → txNum0) prefix-sum map to assign monotonic TxNums to blocks
/// during PhaseC-HistoryIndexBuild's main scan. The only piece of per-block state required for that
/// is `nTx` (block-local transaction count). Reading the full payload (which includes
/// all txHashes, ~32B each) would multiply the I/O cost ~1000× with no functional
/// benefit.
///
/// Why a separate reader from Controller's existing frame parser: Controller.cpp's
/// `parsePhaseAFrameMeta` takes a full-payload `QByteArray` as input. Our consumer
/// never wants the full payload, so exposing a streaming reader that seek()s past
/// unneeded bytes is strictly cheaper.
///
/// Integrity: this reader does NOT validate the per-frame CRC32. Full CRC validation
/// requires reading the entire payload (~50–100 KB per block × 900k blocks ≈ 45 GB on
/// mainnet). Operators who want bit-rot defense should run Phase A's own recovery
/// path first; by the time PhaseC-HistoryIndexBuild runs, PHASE_B_READY is set, which is already a
/// strong signal that the segment files parsed cleanly at that earlier point.
///
/// Frame format (from src/Controller.cpp, ~line 354 and 392):
///   Frame header (16 bytes, little-endian):
///     u32 magic          = 0x50414631 ("PAF1")
///     u32 payloadSize
///     u32 payloadCrc     (IEEE CRC32, over payload only — not validated here)
///     u32 frameVersion   = 1
///   Frame payload (payloadSize bytes, little-endian — first 80 bytes needed):
///     u32 payloadVersion = 1
///     u64 height
///     u64 sizeBytes
///     u64 estSizeBytes
///     u32 nTx
///     u32 nIns
///     u32 nOuts
///     u32 nSH
///     u32 headerLen
///     [32 bytes blockHash]  ← also captured for reorg-safety checks
///     ... (remaining bytes ignored: header, txHashes)
namespace PhaseASegmentReader {

struct BlockMeta {
    /// Block height (Phase A frames encode as u64; we keep the full range here, the
    /// caller is free to narrow to u32 when building its own indexes).
    quint64 height = 0;
    /// Number of transactions in this block.
    quint32 nTx = 0;
    /// Block hash (32 bytes, little-endian internal representation — i.e. the raw bytes
    /// Phase A wrote via `BTC::Hash2ByteArrayRev(cblock.GetHash())`, which yields the
    /// big-endian display form when read as hex). Empty for short/test frames.
    QByteArray blockHash;
};

struct ScanStats {
    /// Number of frames successfully decoded across all segment files.
    quint64 framesRead = 0;
    /// Number of `segment-NNNNNN.paseg` files visited (not counting shard files or
    /// other unrelated entries in the directory).
    quint64 segmentFilesVisited = 0;
    /// Running total of nTx across every frame seen.
    quint64 totalTxCount = 0;
    /// Min / max heights observed; 0 if no frames read. Since Phase A may write blocks
    /// in any order within a segment file, `maxHeight - minHeight + 1 != framesRead`
    /// is possible (gaps). The caller is responsible for validating contiguity if needed.
    quint64 minHeight = 0;
    quint64 maxHeight = 0;
};

/// Callback signature for minimal streaming scan. Return false to abort the scan
/// cleanly (treated as success, not error). Return true to continue.
using FrameCallback = std::function<bool(const BlockMeta &)>;

/// Scan every `segment-NNNNNN.paseg` file in `segmentDir`, visiting files in
/// ascending segment-index order, yielding `(height, nTx)` per frame to `callback`.
/// Skips any file whose name does NOT match the segment regex (sharded files, stray
/// artifacts, directories).
///
/// Returns true on success; false on I/O error, malformed frame, or magic/version
/// mismatch. On false, `*errorOut` (if non-null) is populated with a human-readable
/// reason; partial progress is reflected in `*statsOut` if provided.
///
/// Thread-safety: reentrant across distinct `segmentDir` values; a single directory
/// should not be scanned concurrently by multiple callers.
bool scanMinimal(const QString &segmentDir,
                 const FrameCallback &callback,
                 ScanStats *statsOut,
                 QString *errorOut);

/// Output of buildTxNum0PrefixSum. `txNum0ByHeight[h]` is the cumulative number of
/// transactions across heights `[0, h)` — i.e., the txNum that the first transaction
/// at block `h` should be assigned.
///
/// Access invariants:
///   - size() == maxHeight + 1 after a successful build (indexed [0, maxHeight]).
///   - txNum0ByHeight[0] == 0 always.
///   - txNum0ByHeight[h + 1] - txNum0ByHeight[h] == nTx(h) for every h in [0, maxHeight).
struct PrefixSumResult {
    std::vector<quint64> txNum0ByHeight;
    quint64 totalTxCount = 0;
    quint32 minHeight = 0;
    quint32 maxHeight = 0;
    /// Set to true if the scan observed a height gap — i.e. some block in
    /// [minHeight, maxHeight] was never seen. The caller must decide whether this is
    /// tolerable. PhaseC-HistoryIndexBuild treats a gap as fatal and falls back to traditional Phase C.
    bool hasGap = false;
    /// Block hash at `maxHeight` as captured by Phase A (big-endian display form, 32
    /// bytes). Used by PhaseC-HistoryIndexBuild to pre-flight-check that bitcoind's canonical chain
    /// still contains this hash — if it was orphaned by a reorg between Phase A end
    /// and PhaseC-HistoryIndexBuild start, the prefix-sum is stale and the builder must abort cleanly
    /// before writing anything to the DRAs.
    QByteArray maxHeightHash;
    /// Per-height block hash table (size `maxHeight + 1` on success, or empty on
    /// failure). Each entry is a 32-byte big-endian display-form hash — same form as
    /// `maxHeightHash`. Heights where no frame was ever seen (gaps) have empty
    /// QByteArrays; callers must skip those. Used by PhaseC-HistoryIndexBuild's reorg-recovery to
    /// binary-search backwards for the split point between the captured `.paseg`
    /// chain and bitcoind's current canonical chain.
    ///
    /// Memory footprint: ~32 bytes per height. At BTC mainnet H=900k that's ~29 MB —
    /// comparable to the prefix-sum vector's own ~7 MB. Populated on every
    /// `buildTxNum0PrefixSum` call regardless of whether recovery is needed, because
    /// the scan already reads the hash per frame (free at this point).
    std::vector<QByteArray> blockHashByHeight;
};

/// Convenience: scan every segment file and build a (height → txNum0) prefix-sum map
/// spanning `[0, maxHeight]`. Returns false on I/O error or if the scan completed but
/// produced no frames (empty directory).
///
/// Heights outside `[minHeight, maxHeight]` that happen to be covered by the result
/// vector (i.e., heights < minHeight, if minHeight > 0) will have `txNum0ByHeight[h] == 0`
/// — the caller should use `minHeight` / `maxHeight` to know the valid range.
bool buildTxNum0PrefixSum(const QString &segmentDir,
                          PrefixSumResult *out,
                          QString *errorOut);

} // namespace PhaseASegmentReader
