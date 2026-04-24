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

#include "Tests.h"

#include <QByteArray>
#include <QDataStream>
#include <QDir>
#include <QFile>
#include <QTemporaryDir>

#include <vector>

namespace {

// Frame constants — must match src/Controller.cpp and src/PhaseASegmentReader.cpp.
constexpr quint32 kFrameMagic   = 0x50414631u;
constexpr quint32 kFrameVersion = 1u;
constexpr quint32 kPayloadVersion = 1u;

// ---------------------------------------------------------------------------
// Test-only frame builder. Synthesizes valid .paseg frames by hand so the
// tests exercise the reader against bytes laid out exactly as Controller.cpp's
// `buildPhaseAFramePayload` + `buildPhaseAFrameFromPayload` would produce.
// Using our own encoder rather than linking Controller.cpp keeps this test
// suite self-contained and makes any silent divergence between the two
// layouts surface immediately.
// ---------------------------------------------------------------------------

QByteArray buildPayload(quint64 height, quint32 nTx, quint32 headerLen = 0,
                        quint32 nIns = 0, quint32 nOuts = 0, quint32 nSH = 0,
                        QByteArray blockHash = QByteArray(32, '\xab'))
{
    if (blockHash.size() != 32)
        throw Exception(QStringLiteral("buildPayload: blockHash must be 32 bytes, got %1").arg(blockHash.size()));
    QByteArray payload;
    QDataStream ds(&payload, QIODevice::WriteOnly);
    ds.setByteOrder(QDataStream::LittleEndian);
    ds << kPayloadVersion;
    ds << height;
    ds << quint64(0);          // sizeBytes
    ds << quint64(0);          // estSizeBytes
    ds << nTx;
    ds << nIns;
    ds << nOuts;
    ds << nSH;
    ds << headerLen;
    // 32-byte block hash
    ds.writeRawData(blockHash.constData(), blockHash.size());
    // header bytes (zero-padded, size = headerLen)
    if (headerLen > 0) {
        QByteArray hdr(int(headerLen), '\x00');
        ds.writeRawData(hdr.constData(), hdr.size());
    }
    // txHashes (nTx × 32 bytes of arbitrary content — content doesn't matter for these tests)
    for (quint32 i = 0; i < nTx; ++i) {
        QByteArray h(32, char(i & 0xff));
        ds.writeRawData(h.constData(), h.size());
    }
    return payload;
}

// Trivial CRC-32/IEEE (polynomial 0xEDB88320, reflected, init 0xFFFFFFFF, xor-out 0xFFFFFFFF).
// Used only by this test file so we can stamp a valid CRC into the frame header. The reader
// itself ignores CRC, but stamping the correct value lets the fixture also work with any
// future strict-integrity mode without rewriting the test setup.
quint32 crc32ieee(const char *data, int len) {
    quint32 crc = 0xFFFFFFFFu;
    for (int i = 0; i < len; ++i) {
        crc ^= quint8(data[i]);
        for (int b = 0; b < 8; ++b)
            crc = (crc >> 1) ^ (0xEDB88320u & -qint32(crc & 1u));
    }
    return crc ^ 0xFFFFFFFFu;
}

QByteArray buildFrame(const QByteArray &payload) {
    QByteArray frame;
    QDataStream ds(&frame, QIODevice::WriteOnly);
    ds.setByteOrder(QDataStream::LittleEndian);
    ds << kFrameMagic;
    ds << quint32(payload.size());
    ds << crc32ieee(payload.constData(), payload.size());
    ds << kFrameVersion;
    frame.append(payload);
    return frame;
}

void writeSegmentFile(const QString &path, const std::vector<QByteArray> &frames) {
    QFile f(path);
    if (!f.open(QIODevice::WriteOnly | QIODevice::Truncate))
        throw Exception(QStringLiteral("cannot open %1 for write").arg(path));
    for (const auto &frame : frames) {
        const auto n = f.write(frame);
        if (n != frame.size())
            throw Exception(QStringLiteral("short write to %1").arg(path));
    }
    f.close();
}

QString segPath(const QString &dir, quint32 index) {
    return QDir(dir).absoluteFilePath(
        QStringLiteral("segment-%1.paseg").arg(index, 6, 10, QLatin1Char('0')));
}

} // anonymous namespace

TEST_SUITE(phase_a_segment_reader) {

    // ==============================================
    // scanMinimal: empty directory is not an error
    // ==============================================
    TEST_CASE(empty_directory_returns_success) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        PhaseASegmentReader::ScanStats stats;
        QString err;
        const bool ok = PhaseASegmentReader::scanMinimal(tdir.path(),
            [](const PhaseASegmentReader::BlockMeta &) { return true; },
            &stats, &err);
        TEST_CHECK(ok);
        TEST_CHECK_EQUAL(stats.framesRead, 0u);
        TEST_CHECK_EQUAL(stats.segmentFilesVisited, 0u);
        TEST_CHECK(err.isEmpty());
    };

    // ==============================================
    // scanMinimal: single frame extracted correctly
    // ==============================================
    TEST_CASE(single_frame_extract) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        std::vector<QByteArray> frames{ buildFrame(buildPayload(/*height*/ 42, /*nTx*/ 7)) };
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        std::vector<PhaseASegmentReader::BlockMeta> seen;
        QString err;
        const bool ok = PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &m) { seen.push_back(m); return true; },
            nullptr, &err);
        TEST_CHECK(ok);
        TEST_CHECK_EQUAL(seen.size(), size_t(1));
        TEST_CHECK_EQUAL(seen[0].height, 42u);
        TEST_CHECK_EQUAL(seen[0].nTx, 7u);
    };

    // ==============================================
    // scanMinimal: multi-frame single file, ordered delivery
    // ==============================================
    TEST_CASE(multi_frame_single_file) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        std::vector<QByteArray> frames;
        for (quint32 h = 100; h < 110; ++h) {
            frames.push_back(buildFrame(buildPayload(h, h /* nTx = height for test */)));
        }
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        std::vector<PhaseASegmentReader::BlockMeta> seen;
        PhaseASegmentReader::ScanStats stats;
        QString err;
        TEST_CHECK(PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &m) { seen.push_back(m); return true; },
            &stats, &err));

        TEST_CHECK_EQUAL(seen.size(), size_t(10));
        for (size_t i = 0; i < seen.size(); ++i) {
            TEST_CHECK_EQUAL(seen[i].height, 100u + i);
            TEST_CHECK_EQUAL(seen[i].nTx, quint32(100u + i));
        }
        TEST_CHECK_EQUAL(stats.framesRead, 10u);
        TEST_CHECK_EQUAL(stats.segmentFilesVisited, 1u);
        TEST_CHECK_EQUAL(stats.minHeight, 100u);
        TEST_CHECK_EQUAL(stats.maxHeight, 109u);
    };

    // ==============================================
    // scanMinimal: multiple segment files, visited in ascending index order
    // ==============================================
    TEST_CASE(multiple_segment_files_ordered) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Write three segments with non-overlapping heights, in non-alphabetical ordering
        // of file *creation* to prove we're picking up ordering from index, not filesystem.
        writeSegmentFile(segPath(tdir.path(), 3),
                         { buildFrame(buildPayload(300, 3)), buildFrame(buildPayload(301, 3)) });
        writeSegmentFile(segPath(tdir.path(), 1),
                         { buildFrame(buildPayload(100, 1)), buildFrame(buildPayload(101, 1)) });
        writeSegmentFile(segPath(tdir.path(), 2),
                         { buildFrame(buildPayload(200, 2)), buildFrame(buildPayload(201, 2)) });

        std::vector<quint64> heightsSeen;
        PhaseASegmentReader::ScanStats stats;
        QString err;
        TEST_CHECK(PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &m) { heightsSeen.push_back(m.height); return true; },
            &stats, &err));

        // Segments must be visited in index ascending order: 1, 2, 3.
        const std::vector<quint64> expected{100, 101, 200, 201, 300, 301};
        TEST_CHECK(heightsSeen == expected);
        TEST_CHECK_EQUAL(stats.segmentFilesVisited, 3u);
        TEST_CHECK_EQUAL(stats.framesRead, 6u);
    };

    // ==============================================
    // scanMinimal: shard files (segment-shard-NN.paseg) ARE visited alongside rotation files
    // ==============================================
    TEST_CASE(shard_files_included) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Rotation-style segment (index 1) contains one frame at height 500.
        writeSegmentFile(segPath(tdir.path(), 1),
                         { buildFrame(buildPayload(500, 5)) });

        // Two shard files at different heights.
        const QString shard0 = QDir(tdir.path()).absoluteFilePath(
            QStringLiteral("segment-shard-00.paseg"));
        const QString shard1 = QDir(tdir.path()).absoluteFilePath(
            QStringLiteral("segment-shard-01.paseg"));
        writeSegmentFile(shard0, { buildFrame(buildPayload(501, 2)) });
        writeSegmentFile(shard1, { buildFrame(buildPayload(502, 3)) });

        PhaseASegmentReader::ScanStats stats;
        QString err;
        std::vector<quint64> heights;
        TEST_CHECK(PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &m) { heights.push_back(m.height); return true; },
            &stats, &err));
        // All three files visited; rotation files first, then shards by index.
        TEST_CHECK_EQUAL(stats.segmentFilesVisited, 3u);
        TEST_CHECK_EQUAL(heights.size(), size_t(3));
        TEST_CHECK_EQUAL(heights[0], 500u);  // rotation file
        TEST_CHECK_EQUAL(heights[1], 501u);  // shard-00
        TEST_CHECK_EQUAL(heights[2], 502u);  // shard-01
    };

    // ==============================================
    // scanMinimal: malformed magic → error
    // ==============================================
    TEST_CASE(bad_magic_rejected) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Hand-craft a frame with wrong magic.
        QByteArray payload = buildPayload(1, 1);
        QByteArray frame;
        QDataStream ds(&frame, QIODevice::WriteOnly);
        ds.setByteOrder(QDataStream::LittleEndian);
        ds << quint32(0xdeadbeef);   // wrong magic
        ds << quint32(payload.size());
        ds << quint32(0);             // crc (ignored by reader)
        ds << kFrameVersion;
        frame.append(payload);
        writeSegmentFile(segPath(tdir.path(), 1), { frame });

        PhaseASegmentReader::ScanStats stats;
        QString err;
        const bool ok = PhaseASegmentReader::scanMinimal(tdir.path(),
            [](const PhaseASegmentReader::BlockMeta &) { return true; },
            &stats, &err);
        TEST_CHECK(!ok);
        TEST_CHECK(err.contains("magic"));
    };

    // ==============================================
    // scanMinimal: wrong frame version → error
    // ==============================================
    TEST_CASE(wrong_frame_version_rejected) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        QByteArray payload = buildPayload(1, 1);
        QByteArray frame;
        QDataStream ds(&frame, QIODevice::WriteOnly);
        ds.setByteOrder(QDataStream::LittleEndian);
        ds << kFrameMagic;
        ds << quint32(payload.size());
        ds << quint32(0);
        ds << quint32(99);            // wrong frame version
        frame.append(payload);
        writeSegmentFile(segPath(tdir.path(), 1), { frame });

        QString err;
        TEST_CHECK(!PhaseASegmentReader::scanMinimal(tdir.path(),
            [](const PhaseASegmentReader::BlockMeta &) { return true; },
            nullptr, &err));
        TEST_CHECK(err.contains("version"));
    };

    // ==============================================
    // scanMinimal: truncated frame header → error
    // ==============================================
    TEST_CASE(truncated_frame_header) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        QFile f(segPath(tdir.path(), 1));
        TEST_CHECK(f.open(QIODevice::WriteOnly));
        // Write only 10 bytes of what should be a 16-byte frame header.
        f.write(QByteArray(10, '\x00'));
        f.close();

        QString err;
        TEST_CHECK(!PhaseASegmentReader::scanMinimal(tdir.path(),
            [](const PhaseASegmentReader::BlockMeta &) { return true; },
            nullptr, &err));
        TEST_CHECK(err.contains("truncated") || err.contains("frame header"));
    };

    // ==============================================
    // scanMinimal: truncated payload → error
    // ==============================================
    TEST_CASE(truncated_payload) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Build a valid frame, then chop off the last 20 bytes of payload.
        QByteArray payload = buildPayload(1, 1, /*headerLen*/ 80);
        QByteArray frame = buildFrame(payload);
        frame.truncate(frame.size() - 20);
        QFile f(segPath(tdir.path(), 1));
        TEST_CHECK(f.open(QIODevice::WriteOnly));
        f.write(frame);
        f.close();

        QString err;
        TEST_CHECK(!PhaseASegmentReader::scanMinimal(tdir.path(),
            [](const PhaseASegmentReader::BlockMeta &) { return true; },
            nullptr, &err));
    };

    // ==============================================
    // scanMinimal: callback returning false aborts scan cleanly (not an error)
    // ==============================================
    TEST_CASE(callback_abort_is_not_error) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        std::vector<QByteArray> frames;
        for (quint32 h = 0; h < 100; ++h) frames.push_back(buildFrame(buildPayload(h, 1)));
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        int count = 0;
        QString err;
        const bool ok = PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &) {
                ++count;
                return count < 5;   // stop after 5th
            }, nullptr, &err);
        TEST_CHECK(ok);
        TEST_CHECK_EQUAL(count, 5);
    };

    // ==============================================
    // scanMinimal: payload smaller than 32 bytes is tolerated (skipped)
    // (mirrors parsePhaseAFrameMeta's lenient handling of legacy/test frames)
    // ==============================================
    TEST_CASE(short_payload_tolerated) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // 12-byte payload: version (u32) + height (u64), no nTx field. This matches the
        // `buildPhaseATestFrame` shape in Controller.cpp.
        QByteArray payload;
        QDataStream ps(&payload, QIODevice::WriteOnly);
        ps.setByteOrder(QDataStream::LittleEndian);
        ps << kPayloadVersion;
        ps << quint64(7);
        const QByteArray frame1 = buildFrame(payload);
        const QByteArray frame2 = buildFrame(buildPayload(8, 3));
        writeSegmentFile(segPath(tdir.path(), 1), { frame1, frame2 });

        std::vector<PhaseASegmentReader::BlockMeta> seen;
        QString err;
        TEST_CHECK(PhaseASegmentReader::scanMinimal(tdir.path(),
            [&](const PhaseASegmentReader::BlockMeta &m) { seen.push_back(m); return true; },
            nullptr, &err));
        // The short frame is skipped; only the full frame produces a BlockMeta callback.
        TEST_CHECK_EQUAL(seen.size(), size_t(1));
        TEST_CHECK_EQUAL(seen[0].height, 8u);
        TEST_CHECK_EQUAL(seen[0].nTx, 3u);
    };

    // ==============================================
    // buildTxNum0PrefixSum: correctness on contiguous heights
    // ==============================================
    TEST_CASE(prefix_sum_contiguous) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        std::vector<QByteArray> frames;
        // heights 0..4, nTx = 2, 3, 5, 7, 11
        const quint32 nTx[] = {2, 3, 5, 7, 11};
        for (quint32 h = 0; h < 5; ++h)
            frames.push_back(buildFrame(buildPayload(h, nTx[h])));
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        PhaseASegmentReader::PrefixSumResult result;
        QString err;
        TEST_CHECK(PhaseASegmentReader::buildTxNum0PrefixSum(tdir.path(), &result, &err));

        TEST_CHECK_EQUAL(result.minHeight, 0u);
        TEST_CHECK_EQUAL(result.maxHeight, 4u);
        TEST_CHECK(!result.hasGap);
        TEST_CHECK_EQUAL(result.totalTxCount, 28u);     // 2+3+5+7+11
        TEST_CHECK_EQUAL(result.txNum0ByHeight.size(), size_t(5));
        TEST_CHECK_EQUAL(result.txNum0ByHeight[0], 0u);
        TEST_CHECK_EQUAL(result.txNum0ByHeight[1], 2u);
        TEST_CHECK_EQUAL(result.txNum0ByHeight[2], 5u);   // 2+3
        TEST_CHECK_EQUAL(result.txNum0ByHeight[3], 10u);  // 2+3+5
        TEST_CHECK_EQUAL(result.txNum0ByHeight[4], 17u);  // 2+3+5+7
    };

    // ==============================================
    // buildTxNum0PrefixSum: detects height gaps
    // ==============================================
    TEST_CASE(prefix_sum_detects_gaps) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Heights 0, 1, 3 (missing 2).
        std::vector<QByteArray> frames = {
            buildFrame(buildPayload(0, 2)),
            buildFrame(buildPayload(1, 3)),
            buildFrame(buildPayload(3, 7)),
        };
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        PhaseASegmentReader::PrefixSumResult result;
        QString err;
        TEST_CHECK(PhaseASegmentReader::buildTxNum0PrefixSum(tdir.path(), &result, &err));
        TEST_CHECK(result.hasGap);
        TEST_CHECK_EQUAL(result.minHeight, 0u);
        TEST_CHECK_EQUAL(result.maxHeight, 3u);
    };

    // ==============================================
    // buildTxNum0PrefixSum: heights in arbitrary frame order produce correct map
    // ==============================================
    TEST_CASE(prefix_sum_unordered_input) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        // Emit frames out of height order within a single segment. Valid per Phase A's
        // spec (no strict ordering promised by the writer).
        std::vector<QByteArray> frames = {
            buildFrame(buildPayload(2, 5)),
            buildFrame(buildPayload(0, 1)),
            buildFrame(buildPayload(1, 3)),
        };
        writeSegmentFile(segPath(tdir.path(), 1), frames);

        PhaseASegmentReader::PrefixSumResult result;
        QString err;
        TEST_CHECK(PhaseASegmentReader::buildTxNum0PrefixSum(tdir.path(), &result, &err));
        TEST_CHECK(!result.hasGap);
        TEST_CHECK_EQUAL(result.totalTxCount, 9u);
        TEST_CHECK_EQUAL(result.txNum0ByHeight[0], 0u);
        TEST_CHECK_EQUAL(result.txNum0ByHeight[1], 1u);
        TEST_CHECK_EQUAL(result.txNum0ByHeight[2], 4u);  // 1+3
    };

    // ==============================================
    // buildTxNum0PrefixSum: maxHeightHash captured from the highest-height frame,
    // last-writer-wins when multiple frames share that height (matches nTx semantics)
    // ==============================================
    TEST_CASE(prefix_sum_captures_max_height_hash) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        QByteArray hashA(32, '\x01');
        QByteArray hashB(32, '\x02');
        QByteArray hashC(32, '\x03');
        QByteArray hashCAlt(32, '\x04');  // Later-seen frame at height 2; should win.

        // Segment 1 writes height 0, 1, 2.
        writeSegmentFile(segPath(tdir.path(), 1), {
            buildFrame(buildPayload(0, 1, 0, 0, 0, 0, hashA)),
            buildFrame(buildPayload(1, 2, 0, 0, 0, 0, hashB)),
            buildFrame(buildPayload(2, 3, 0, 0, 0, 0, hashC)),
        });
        // Segment 2 overwrites height 2 with a different hash.
        writeSegmentFile(segPath(tdir.path(), 2), {
            buildFrame(buildPayload(2, 3, 0, 0, 0, 0, hashCAlt)),
        });

        PhaseASegmentReader::PrefixSumResult result;
        QString err;
        TEST_CHECK(PhaseASegmentReader::buildTxNum0PrefixSum(tdir.path(), &result, &err));
        TEST_CHECK_EQUAL(result.maxHeight, 2u);
        TEST_CHECK_EQUAL(result.maxHeightHash.size(), 32);
        // Last-writer-wins: segment 2's frame at height 2 is visited after segment 1's,
        // so its hash (hashCAlt) overwrites segment 1's (hashC).
        TEST_CHECK(result.maxHeightHash == hashCAlt);
        // blockHashByHeight must be populated for every observed height, with the
        // same last-writer-wins semantics used for `nTxByHeight` and for
        // `maxHeightHash`. Needed for PhaseC-HistoryIndexBuild's reorg recovery to search backwards
        // for the split point.
        TEST_CHECK_EQUAL(result.blockHashByHeight.size(), size_t(3));
        TEST_CHECK(result.blockHashByHeight[0] == hashA);
        TEST_CHECK(result.blockHashByHeight[1] == hashB);
        TEST_CHECK(result.blockHashByHeight[2] == hashCAlt);
    };

    // ==============================================
    // buildTxNum0PrefixSum: empty directory produces empty result
    // ==============================================
    TEST_CASE(prefix_sum_empty_dir) {
        QTemporaryDir tdir;
        TEST_CHECK(tdir.isValid());

        PhaseASegmentReader::PrefixSumResult result;
        QString err;
        TEST_CHECK(PhaseASegmentReader::buildTxNum0PrefixSum(tdir.path(), &result, &err));
        TEST_CHECK(result.txNum0ByHeight.empty());
        TEST_CHECK_EQUAL(result.totalTxCount, 0u);
    };

} TEST_SUITE_END()
