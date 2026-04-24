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
#include "PhaseASegmentReader.h"

#include <QDir>
#include <QFile>
#include <QFileInfo>
#include <QRegularExpression>

#include <algorithm>
#include <cstring>
#include <limits>

namespace PhaseASegmentReader {

namespace {

// Frame format constants — must match src/Controller.cpp (constants kPhaseAFrameMagic
// and kPhaseAFrameVersion). Duplicated here intentionally so this reader compiles without
// pulling in the entire Controller translation unit.
constexpr quint32 kFrameMagic = 0x50414631u;      // "PAF1"
constexpr quint32 kFrameVersion = 1u;
constexpr quint32 kPayloadVersion = 1u;

// Byte layout within the frame header (16 bytes, little-endian).
constexpr int kFrameHeaderSize = 16;
// Byte layout within the per-block payload. Offsets are from the start of the payload,
// which begins at file_offset + 16 bytes (after the frame header).
//   offset 0:  u32 payloadVersion
//   offset 4:  u64 height
//   offset 12: u64 sizeBytes
//   offset 20: u64 estSizeBytes
//   offset 28: u32 nTx
//   offset 32: u32 nIns
//   offset 36: u32 nOuts
//   offset 40: u32 nSH
//   offset 44: u32 headerLen
//   offset 48: 32 bytes blockHash          ← captured for reorg-safety pre-flight check
//   offset 80: ... (ignored)
constexpr int kPayloadPrefixNeeded = 80;
constexpr int kBlockHashSize = 32;
constexpr int kBlockHashOffsetInPrefix = 48;

// Defensive upper bound: the largest legitimate Phase A payload has ~80 fixed bytes +
// headerLen (typically 80) + nTx × 32 (maximum ~50k txHashes on BTC mainnet). 100 MiB
// is conservative and catches corruption-style garbage payloadSize fields.
constexpr quint32 kMaxReasonablePayloadSize = 100u * 1024u * 1024u;

/// Read exactly `n` bytes from `f` into `dst`. Returns true on full read,
/// false on short read or I/O error.
bool readExact(QFile &f, char *dst, qint64 n) {
    qint64 got = 0;
    while (got < n) {
        const qint64 chunk = f.read(dst + got, n - got);
        if (chunk <= 0)
            return false;
        got += chunk;
    }
    return true;
}

/// Little-endian decode of a u32 from the given byte pointer. Caller must ensure
/// `p` points to at least 4 readable bytes.
inline quint32 decU32LE(const char *p) {
    const auto *b = reinterpret_cast<const unsigned char*>(p);
    return (quint32(b[0])      ) | (quint32(b[1]) <<  8)
         | (quint32(b[2]) << 16) | (quint32(b[3]) << 24);
}

/// Little-endian decode of a u64. Same caveat as decU32LE.
inline quint64 decU64LE(const char *p) {
    const auto *b = reinterpret_cast<const unsigned char*>(p);
    return (quint64(b[0])      ) | (quint64(b[1]) <<  8)
         | (quint64(b[2]) << 16) | (quint64(b[3]) << 24)
         | (quint64(b[4]) << 32) | (quint64(b[5]) << 40)
         | (quint64(b[6]) << 48) | (quint64(b[7]) << 56);
}

/// Enumerate Phase A segment files under `dir`. Accepts both capture variants:
///   - `segment-NNNNNN.paseg`       — rotation-style single-writer captures
///   - `segment-shard-NN.paseg`     — sharded concurrent-writer captures
/// Both use the same PAF1 frame format (verified by inspecting produced files in
/// regtest), and Fulcrum's own Phase B ingest enumerates both via
/// `kPhaseASegmentFilePattern + kPhaseAShardFilePattern` (src/Controller.cpp:76-77).
/// If we only scanned the first pattern, we'd miss ALL the block metadata whenever
/// Phase A chose the sharded path — which is the default on any multi-shard setup.
///
/// The two filename styles are NOT disjoint by height: a block's frame may appear in
/// either shape depending on Phase A's capture mode. `buildTxNum0PrefixSum` is height-
/// keyed and idempotent — duplicate (height, nTx) pairs across files overwrite to the
/// same value, so the dedup is trivially safe.
struct SegmentEntry {
    QString filePath;
    /// Sort key. Rotation files get their numeric segment index; shard files get a
    /// large constant offset + shard index, so rotation files are always visited
    /// first. Order within a group is the only thing that matters for deterministic
    /// reproducibility — the prefix-sum build doesn't care about file order itself.
    quint64 sortKey = 0;
};

std::vector<SegmentEntry> listSegmentFiles(const QString &dir) {
    std::vector<SegmentEntry> out;
    static const QRegularExpression reRotation(QStringLiteral("^segment-(\\d+)\\.paseg$"));
    static const QRegularExpression reShard   (QStringLiteral("^segment-shard-(\\d+)\\.paseg$"));

    QDir d(dir);
    if (!d.exists())
        return out;
    const auto entries = d.entryList(QStringList() << QStringLiteral("segment-*.paseg"),
                                     QDir::Files | QDir::Readable, QDir::Name);
    for (const QString &name : entries) {
        bool ok = false;
        quint64 key = 0;
        if (const auto m = reRotation.match(name); m.hasMatch()) {
            key = m.capturedView(1).toUInt(&ok);
        } else if (const auto m2 = reShard.match(name); m2.hasMatch()) {
            // Shard index is typically small (0..255). Shift above uint32::max so it
            // always sorts AFTER any rotation segment.
            const quint64 shardIdx = m2.capturedView(1).toULongLong(&ok);
            key = (1ULL << 32) + shardIdx;
        } else {
            continue; // unrelated .paseg-ish file
        }
        if (!ok)
            continue;
        out.push_back(SegmentEntry{d.absoluteFilePath(name), key});
    }
    std::sort(out.begin(), out.end(),
              [](const SegmentEntry &a, const SegmentEntry &b) { return a.sortKey < b.sortKey; });
    return out;
}

} // anonymous namespace

// ---------------------------------------------------------------------------

bool scanMinimal(const QString &segmentDir,
                 const FrameCallback &callback,
                 ScanStats *statsOut,
                 QString *errorOut)
{
    if (statsOut) *statsOut = ScanStats{};

    const auto segments = listSegmentFiles(segmentDir);
    if (segments.empty()) {
        // Empty directory is not an error per se — the caller will decide whether to
        // treat "no Phase A segments" as fatal. We just report zero stats.
        return true;
    }

    bool firstFrame = true;
    char frameHeaderBuf[kFrameHeaderSize];
    char payloadPrefixBuf[kPayloadPrefixNeeded];

    for (const auto &seg : segments) {
        QFile f(seg.filePath);
        if (!f.open(QIODevice::ReadOnly)) {
            if (errorOut) *errorOut = QStringLiteral("cannot open segment file '%1': %2")
                                          .arg(seg.filePath, f.errorString());
            return false;
        }
        if (statsOut) ++statsOut->segmentFilesVisited;

        for (;;) {
            const qint64 pos = f.pos();
            if (pos >= f.size())
                break;

            if (!readExact(f, frameHeaderBuf, kFrameHeaderSize)) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: truncated frame header")
                                              .arg(seg.filePath).arg(pos);
                return false;
            }
            const quint32 magic        = decU32LE(frameHeaderBuf + 0);
            const quint32 payloadSize  = decU32LE(frameHeaderBuf + 4);
            // Byte 8..11 is payloadCrc — skipped, see class-level comment about CRC.
            const quint32 frameVersion = decU32LE(frameHeaderBuf + 12);

            if (magic != kFrameMagic) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: bad frame magic 0x%3 (expected 0x%4)")
                                              .arg(seg.filePath).arg(pos)
                                              .arg(magic, 8, 16, QLatin1Char('0'))
                                              .arg(kFrameMagic, 8, 16, QLatin1Char('0'));
                return false;
            }
            if (frameVersion != kFrameVersion) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: unsupported frame version %3 (expected %4)")
                                              .arg(seg.filePath).arg(pos)
                                              .arg(frameVersion).arg(kFrameVersion);
                return false;
            }
            if (payloadSize == 0 || payloadSize > kMaxReasonablePayloadSize) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: implausible payloadSize %3")
                                              .arg(seg.filePath).arg(pos).arg(payloadSize);
                return false;
            }
            if (payloadSize < kPayloadPrefixNeeded) {
                // A frame smaller than 32 bytes of payload can't contain nTx. Phase A's test
                // frames are smaller (just version+height), which we only ever expect in unit
                // tests. In that case the frame has no nTx; skip it and keep going. This
                // mirrors `parsePhaseAFrameMeta`'s lenient behavior for short payloads.
                if (!f.seek(pos + kFrameHeaderSize + qint64(payloadSize))) {
                    if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: seek past short payload failed")
                                                  .arg(seg.filePath).arg(pos);
                    return false;
                }
                continue;
            }

            if (!readExact(f, payloadPrefixBuf, kPayloadPrefixNeeded)) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: truncated payload prefix")
                                              .arg(seg.filePath).arg(pos);
                return false;
            }
            const quint32 payloadVersion = decU32LE(payloadPrefixBuf + 0);
            const quint64 height         = decU64LE(payloadPrefixBuf + 4);
            // bytes 12..19 = sizeBytes (ignored), 20..27 = estSizeBytes (ignored)
            const quint32 nTx            = decU32LE(payloadPrefixBuf + 28);
            // bytes 32..47 = nIns/nOuts/nSH/headerLen (ignored).
            // bytes 48..79 = 32-byte block hash in big-endian display form (the way
            // Phase A captured it via BTC::Hash2ByteArrayRev). We capture it here so
            // PhaseC-HistoryIndexBuild can pre-flight-verify that bitcoind still has this block in the
            // canonical chain before trusting the prefix-sum. Safe because we already
            // require 80 payload bytes up front via kPayloadPrefixNeeded.

            if (payloadVersion != kPayloadVersion) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: unsupported payload version %3")
                                              .arg(seg.filePath).arg(pos).arg(payloadVersion);
                return false;
            }

            // Seek past the remaining payload bytes we don't care about.
            const qint64 afterPayload = pos + kFrameHeaderSize + qint64(payloadSize);
            if (afterPayload > f.size()) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: payload extends past EOF (need %3, file size %4)")
                                              .arg(seg.filePath).arg(pos).arg(afterPayload).arg(f.size());
                return false;
            }
            if (!f.seek(afterPayload)) {
                if (errorOut) *errorOut = QStringLiteral("segment '%1' at offset %2: seek past payload failed")
                                              .arg(seg.filePath).arg(pos);
                return false;
            }

            BlockMeta meta;
            meta.height = height;
            meta.nTx = nTx;
            // The 32 bytes starting at `kBlockHashOffsetInPrefix` within the prefix buffer
            // are the block hash Phase A captured at block-arrival time. We don't validate
            // content here — the caller is responsible for deciding whether a zero hash is
            // acceptable (none of Phase A's real-block paths produce one).
            meta.blockHash = QByteArray(payloadPrefixBuf + kBlockHashOffsetInPrefix, kBlockHashSize);

            if (statsOut) {
                ++statsOut->framesRead;
                statsOut->totalTxCount += nTx;
                if (firstFrame) {
                    statsOut->minHeight = height;
                    statsOut->maxHeight = height;
                    firstFrame = false;
                } else {
                    if (height < statsOut->minHeight) statsOut->minHeight = height;
                    if (height > statsOut->maxHeight) statsOut->maxHeight = height;
                }
            } else if (firstFrame) {
                firstFrame = false;
            }

            if (callback && !callback(meta)) {
                // Caller requested early termination. This is NOT an error.
                return true;
            }
        }
    }

    return true;
}

// ---------------------------------------------------------------------------

bool buildTxNum0PrefixSum(const QString &segmentDir,
                          PrefixSumResult *out,
                          QString *errorOut)
{
    if (!out) {
        if (errorOut) *errorOut = QStringLiteral("buildTxNum0PrefixSum requires out!=null");
        return false;
    }
    *out = PrefixSumResult{};

    // First pass collects all (height, nTx) into a dense vector indexed by height.
    // Phase A may write frames in any order, so we materialize into a map-like structure
    // (we use a direct vector since heights are 0-based and dense in practice) and then
    // compute the prefix sum after the scan completes.
    //
    // Memory footprint: ~4 bytes per height. At BTC mainnet H=900k that's ~3.5 MB —
    // trivial. Bounded by the maxHeight we observe; reallocations are exponential.
    std::vector<quint32> nTxByHeight;
    // Sentinel marker: start with all zeros, set actual value as we see each frame.
    // To detect gaps we use a bitset of which heights we've observed.
    std::vector<uint8_t> seen;
    // Per-height captured block hash (big-endian display form). Same last-writer-wins
    // semantics as `nTxByHeight`: if the same height appears in multiple frames, the
    // last-visited frame's hash wins. Populated in parallel with `nTxByHeight`.
    std::vector<QByteArray> hashByHeight;

    quint64 framesSeen = 0;
    quint64 totalTx = 0;
    quint32 minH = std::numeric_limits<quint32>::max();
    quint32 maxH = 0;
    bool anyFrame = false;

    // Remember the block hash captured at the current-max height. Since Phase A writes
    // frames in any order within / across segment files, the hash we associate with
    // `maxH` must be updated whenever we see a frame at a new higher height OR at the
    // existing `maxH` (last-writer-wins mirrors how `nTxByHeight[h]` is overwritten).
    QByteArray maxHash;

    ScanStats stats;
    const bool ok = scanMinimal(segmentDir,
        [&](const BlockMeta &m) {
            if (m.height > std::numeric_limits<quint32>::max()) {
                // Out of range for a height we can index. Caller's problem — we skip
                // silently here; the outer scan will still count it in framesRead.
                return true;
            }
            const quint32 h32 = quint32(m.height);
            if (h32 >= nTxByHeight.size()) {
                nTxByHeight.resize(h32 + 1, 0u);
                seen.resize(h32 + 1, 0u);
                hashByHeight.resize(h32 + 1);
            }
            nTxByHeight[h32] = m.nTx;
            seen[h32] = 1u;
            hashByHeight[h32] = m.blockHash;
            ++framesSeen;
            totalTx += m.nTx;
            if (h32 < minH) minH = h32;
            if (h32 >= maxH) {
                maxH = h32;
                maxHash = m.blockHash;
            }
            anyFrame = true;
            return true;
        }, &stats, errorOut);

    if (!ok)
        return false;
    if (!anyFrame) {
        // Empty segment directory. Return true with empty result — caller decides.
        return true;
    }

    // Detect gaps in the observed range [minH, maxH].
    bool hasGap = false;
    for (quint32 h = minH; h <= maxH; ++h) {
        if (!seen[h]) {
            hasGap = true;
            break;
        }
    }

    // Compute the prefix sum. txNum0ByHeight[0] = 0, txNum0ByHeight[h+1] = txNum0ByHeight[h] + nTx[h].
    std::vector<quint64> prefix(size_t(maxH) + 1u + 1u, 0u); // +1 slot so [maxH+1] is valid
    for (quint32 h = 0; h <= maxH; ++h) {
        prefix[h + 1u] = prefix[h] + quint64(h < nTxByHeight.size() ? nTxByHeight[h] : 0u);
    }
    // Drop the trailing +1 slot — caller-visible vector is [0, maxH].
    prefix.pop_back();

    out->txNum0ByHeight = std::move(prefix);
    out->totalTxCount = totalTx;
    out->minHeight = minH;
    out->maxHeight = maxH;
    out->hasGap = hasGap;
    out->maxHeightHash = std::move(maxHash);
    // Shrink hashByHeight to exactly maxH+1 entries (guaranteed valid, see comments
    // above). Lower heights that were never observed (gaps or below minH) remain empty
    // QByteArrays and are handled by the caller.
    hashByHeight.resize(size_t(maxH) + 1u);
    out->blockHashByHeight = std::move(hashByHeight);
    return true;
}

} // namespace PhaseASegmentReader
