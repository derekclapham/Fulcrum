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

#include "Tests.h"
#include "Controller.h"

#include <QDir>
#include <QFile>
#include <QTemporaryDir>

#include <algorithm>
#include <atomic>
#include <mutex>
#include <numeric>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

namespace {

std::vector<unsigned> makeRange(const unsigned begin, const unsigned endInclusive)
{
    std::vector<unsigned> out;
    if (endInclusive < begin)
        return out;
    out.reserve(size_t(endInclusive - begin + 1));
    for (unsigned h = begin; h <= endInclusive; ++h)
        out.push_back(h);
    return out;
}

void appendFrames(const QString &path, const std::vector<unsigned> &heights)
{
    QFile f(path);
    const auto mode = QFile::exists(path) ? (QIODevice::ReadWrite | QIODevice::Append) : QIODevice::WriteOnly;
    if (!f.open(mode))
        throw std::runtime_error(QString("Unable to open test segment file for append: %1").arg(path).toStdString());
    for (const auto h : heights) {
        const auto frame = Controller::buildPhaseATestFrame(h);
        if (f.write(frame) != frame.size())
            throw std::runtime_error(QString("Unable to append test frame to: %1").arg(path).toStdString());
    }
}

QString shardPath(const QDir &dir, const size_t shard)
{
    return dir.filePath(QStringLiteral("segment-shard-%1.paseg").arg(qulonglong(shard), 2, 10, QLatin1Char('0')));
}

void appendHeightToShard(const QDir &dir, const size_t shard, const unsigned height)
{
    appendFrames(shardPath(dir, shard), std::vector<unsigned>{height});
}

void appendTruncatedFrameTail(const QString &path, const unsigned height, const int tailBytes)
{
    const auto frame = Controller::buildPhaseATestFrame(height);
    const int n = std::clamp(tailBytes, 1, int(frame.size() - 1));
    QFile f(path);
    if (!f.open(QIODevice::ReadWrite | QIODevice::Append))
        throw std::runtime_error(QString("Unable to append test frame tail to: %1").arg(path).toStdString());
    if (f.write(frame.constData(), n) != n)
        throw std::runtime_error(QString("Unable to append test frame tail bytes to: %1").arg(path).toStdString());
}

void corruptLastByte(const QString &path)
{
    QFile f(path);
    if (!f.open(QIODevice::ReadWrite))
        throw std::runtime_error(QString("Unable to open file for corruption: %1").arg(path).toStdString());
    if (f.size() <= 0)
        throw std::runtime_error(QString("Cannot corrupt empty file: %1").arg(path).toStdString());
    if (!f.seek(f.size() - 1))
        throw std::runtime_error(QString("Unable to seek file for corruption: %1").arg(path).toStdString());
    const auto b = f.read(1);
    if (b.size() != 1)
        throw std::runtime_error(QString("Unable to read tail byte for corruption: %1").arg(path).toStdString());
    const char flipped = char(quint8(b[0]) ^ quint8(0x5A));
    if (!f.seek(f.size() - 1) || f.write(&flipped, 1) != 1)
        throw std::runtime_error(QString("Unable to write corrupted tail byte: %1").arg(path).toStdString());
}

void corruptFramePayloadByte(const QString &path, const size_t frameIndex)
{
    const auto frameSize = Controller::buildPhaseATestFrame(0u).size();
    if (frameSize <= 20)
        throw std::runtime_error("Unexpected test frame size; cannot corrupt payload byte");
    const qint64 offset = qint64(frameIndex) * qint64(frameSize) + 20; // payload byte inside frame
    QFile f(path);
    if (!f.open(QIODevice::ReadWrite))
        throw std::runtime_error(QString("Unable to open file for frame corruption: %1").arg(path).toStdString());
    if (offset < 0 || offset >= f.size())
        throw std::runtime_error(QString("Frame corruption offset out-of-range for: %1").arg(path).toStdString());
    if (!f.seek(offset))
        throw std::runtime_error(QString("Unable to seek file for frame corruption: %1").arg(path).toStdString());
    const auto b = f.read(1);
    if (b.size() != 1)
        throw std::runtime_error(QString("Unable to read frame payload byte for corruption: %1").arg(path).toStdString());
    const char flipped = char(quint8(b[0]) ^ quint8(0xA5));
    if (!f.seek(offset) || f.write(&flipped, 1) != 1)
        throw std::runtime_error(QString("Unable to write corrupted frame payload byte: %1").arg(path).toStdString());
}

struct ReplayScanResult {
    Controller::PhaseARecoveryCheckpointSummary summary;
    size_t truncatedFiles = 0;
    size_t failedFiles = 0;
    quint64 totalValidFrames = 0;
    std::vector<unsigned> recoveredHeights;
};

ReplayScanResult replaySummaryFromDir(const QString &dirPath, const unsigned baseFloor)
{
    ReplayScanResult out;
    QDir dir(dirPath);
    QStringList files = dir.entryList({QStringLiteral("segment-*.paseg"), QStringLiteral("segment-shard-*.paseg")},
                                      QDir::Files, QDir::Name);
    std::vector<unsigned> heights;
    for (const auto &f : files) {
        const auto res = Controller::recoverPhaseAFrameFileForTest(dir.filePath(f));
        if (!res.ok) {
            ++out.failedFiles;
            continue;
        }
        if (res.truncated)
            ++out.truncatedFiles;
        out.totalValidFrames += res.validFrames;
        out.recoveredHeights.insert(out.recoveredHeights.end(), res.recoveredHeights.begin(), res.recoveredHeights.end());
        heights.insert(heights.end(), res.recoveredHeights.begin(), res.recoveredHeights.end());
    }
    out.summary = Controller::computePhaseARecoveryCheckpoint(std::move(heights), baseFloor);
    return out;
}

} // namespace

TEST_SUITE(phasea_recovery_checkpoint)

TEST_CASE(contiguous_range_from_zero) {
    std::vector<unsigned> heights(32);
    std::iota(heights.begin(), heights.end(), 0u);
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 0u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 31u);
    TEST_CHECK(!s.firstGapHeight.has_value());
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 31u);
    TEST_CHECK_EQUAL(s.inputHeights, 32u);
    TEST_CHECK_EQUAL(s.uniqueHeights, 32u);
    TEST_CHECK_EQUAL(s.duplicateHeights, 0u);
};

TEST_CASE(duplicates_do_not_advance_checkpoint) {
    std::vector<unsigned> heights{0, 1, 2, 2, 2, 3, 3, 4, 6, 7, 7};
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 0u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 4u);
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 5u);
    TEST_CHECK_EQUAL(s.inputHeights, 11u);
    TEST_CHECK_EQUAL(s.uniqueHeights, 7u);
    TEST_CHECK_EQUAL(s.duplicateHeights, 4u);
};

TEST_CASE(base_floor_applies_to_checkpoint) {
    std::vector<unsigned> heights;
    for (unsigned h = 0; h <= 24; ++h)
        if (h != 18u)
            heights.push_back(h);
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 10u);
    TEST_CHECK(s.checkpoint.has_value());
    TEST_CHECK_EQUAL(*s.checkpoint, 17u);
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 18u);
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 24u);
};

TEST_CASE(no_contiguous_height_at_base_floor) {
    std::vector<unsigned> heights{0, 1, 2, 3, 5, 6, 7};
    const auto s = Controller::computePhaseARecoveryCheckpoint(heights, 4u);
    TEST_CHECK(!s.checkpoint.has_value());
    TEST_CHECK(s.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*s.firstGapHeight, 4u);
    TEST_CHECK(s.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*s.maxRecoveredHeight, 7u);
};

TEST_CASE(deterministic_under_permutations) {
    std::vector<unsigned> heights;
    heights.reserve(400);
    for (unsigned h = 1000; h < 1300; ++h) {
        if (h == 1123 || h == 1188)
            continue; // deliberate gaps
        heights.push_back(h);
        if (!(h % 7))
            heights.push_back(h); // duplicates
    }

    const auto expected = Controller::computePhaseARecoveryCheckpoint(heights, 1000u);
    std::mt19937_64 prng(0xB17C0DEULL);
    for (int i = 0; i < 128; ++i) {
        auto shuffled = heights;
        std::shuffle(shuffled.begin(), shuffled.end(), prng);
        const auto got = Controller::computePhaseARecoveryCheckpoint(std::move(shuffled), 1000u);
        TEST_CHECK_EQUAL(got.checkpoint, expected.checkpoint);
        TEST_CHECK_EQUAL(got.firstGapHeight, expected.firstGapHeight);
        TEST_CHECK_EQUAL(got.maxRecoveredHeight, expected.maxRecoveredHeight);
        TEST_CHECK_EQUAL(got.uniqueHeights, expected.uniqueHeights);
        TEST_CHECK_EQUAL(got.duplicateHeights, expected.duplicateHeights);
    }
};

TEST_CASE(frame_recovery_truncates_partial_tail_and_is_idempotent) {
    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    const auto filePath = QDir(tmp.path()).filePath(QStringLiteral("segment-000001.paseg"));

    appendFrames(filePath, makeRange(100u, 104u));
    appendTruncatedFrameTail(filePath, 105u, 7); // simulate crash mid-frame write

    const auto first = Controller::recoverPhaseAFrameFileForTest(filePath);
    TEST_CHECK(first.ok);
    TEST_CHECK(first.truncated);
    TEST_CHECK_EQUAL(first.validFrames, quint64(5));
    TEST_CHECK_EQUAL(first.recoveredHeights.size(), size_t(5));
    TEST_CHECK_EQUAL(first.recoveredHeights.front(), 100u);
    TEST_CHECK_EQUAL(first.recoveredHeights.back(), 104u);

    const auto sizeAfterFirst = QFileInfo(filePath).size();
    TEST_CHECK_EQUAL(quint64(sizeAfterFirst), first.validBytes);

    const auto second = Controller::recoverPhaseAFrameFileForTest(filePath);
    TEST_CHECK(second.ok);
    TEST_CHECK(!second.truncated);
    TEST_CHECK_EQUAL(second.validFrames, first.validFrames);
    TEST_CHECK_EQUAL(second.recoveredHeights, first.recoveredHeights);
    TEST_CHECK_EQUAL(QFileInfo(filePath).size(), sizeAfterFirst);
};

TEST_CASE(frame_recovery_stops_at_crc_corruption) {
    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    const auto filePath = QDir(tmp.path()).filePath(QStringLiteral("segment-000001.paseg"));

    appendFrames(filePath, makeRange(200u, 203u));
    corruptLastByte(filePath); // flips payload byte in final frame; recovery should truncate that frame

    const auto res = Controller::recoverPhaseAFrameFileForTest(filePath);
    TEST_CHECK(res.ok);
    TEST_CHECK(res.truncated);
    TEST_CHECK_EQUAL(res.validFrames, quint64(3));
    TEST_CHECK_EQUAL(res.recoveredHeights.size(), size_t(3));
    TEST_CHECK_EQUAL(res.recoveredHeights.back(), 202u);
};

TEST_CASE(multiple_interrupted_tails_before_restart_recover_to_last_valid_prefix) {
    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    const auto filePath = QDir(tmp.path()).filePath(QStringLiteral("segment-000001.paseg"));

    appendFrames(filePath, makeRange(1200u, 1210u));
    appendTruncatedFrameTail(filePath, 1211u, 5);

    // Simulate additional interrupted writes after the first partial tail without a clean restart.
    QFile f(filePath);
    TEST_CHECK(f.open(QIODevice::ReadWrite | QIODevice::Append));
    const QByteArray junk("crash-junk", 10);
    TEST_CHECK(f.write(junk) == junk.size());
    const auto nextFrame = Controller::buildPhaseATestFrame(1212u);
    TEST_CHECK(f.write(nextFrame.constData(), std::min(9, int(nextFrame.size()) - 1)) > 0);
    f.close();

    const auto first = Controller::recoverPhaseAFrameFileForTest(filePath);
    TEST_CHECK(first.ok);
    TEST_CHECK(first.truncated);
    TEST_CHECK_EQUAL(first.validFrames, quint64(11));
    TEST_CHECK_EQUAL(first.recoveredHeights.size(), size_t(11));
    TEST_CHECK_EQUAL(first.recoveredHeights.front(), 1200u);
    TEST_CHECK_EQUAL(first.recoveredHeights.back(), 1210u);

    const auto second = Controller::recoverPhaseAFrameFileForTest(filePath);
    TEST_CHECK(second.ok);
    TEST_CHECK(!second.truncated);
    TEST_CHECK_EQUAL(second.recoveredHeights, first.recoveredHeights);
};

TEST_CASE(restart_recovery_keeps_checkpoint_stable_after_truncation) {
    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    QDir dir(tmp.path());

    const auto seg1 = dir.filePath(QStringLiteral("segment-000001.paseg"));
    const auto seg2 = dir.filePath(QStringLiteral("segment-000002.paseg"));
    appendFrames(seg1, makeRange(300u, 399u));
    appendFrames(seg2, makeRange(400u, 449u));
    appendTruncatedFrameTail(seg2, 450u, 13); // crash during tail write in later segment

    const auto firstRun = replaySummaryFromDir(tmp.path(), 300u);
    TEST_CHECK(firstRun.summary.checkpoint.has_value());
    TEST_CHECK_EQUAL(*firstRun.summary.checkpoint, 449u);
    TEST_CHECK(firstRun.truncatedFiles >= 1u);

    const auto secondRun = replaySummaryFromDir(tmp.path(), 300u);
    TEST_CHECK(secondRun.summary.checkpoint.has_value());
    TEST_CHECK_EQUAL(*secondRun.summary.checkpoint, 449u);
    TEST_CHECK_EQUAL(secondRun.truncatedFiles, size_t(0));
    TEST_CHECK_EQUAL(secondRun.summary.checkpoint, firstRun.summary.checkpoint);
};

TEST_CASE(shard_generation_change_with_gap_does_not_fast_forward_checkpoint) {
    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    QDir dir(tmp.path());

    // "Old" shard generation
    appendFrames(dir.filePath(QStringLiteral("segment-shard-00.paseg")), makeRange(500u, 560u));

    // "New" shard generation with overlap + a deliberate gap at 575
    std::vector<unsigned> newer;
    newer.reserve(80);
    for (unsigned h = 540u; h <= 620u; ++h) {
        if (h == 575u)
            continue;
        newer.push_back(h);
    }
    appendFrames(dir.filePath(QStringLiteral("segment-shard-01.paseg")), newer);

    const auto run = replaySummaryFromDir(tmp.path(), 500u);
    TEST_CHECK(run.summary.checkpoint.has_value());
    TEST_CHECK_EQUAL(*run.summary.checkpoint, 574u);
    TEST_CHECK(run.summary.firstGapHeight.has_value());
    TEST_CHECK_EQUAL(*run.summary.firstGapHeight, 575u);
    TEST_CHECK(run.summary.maxRecoveredHeight.has_value());
    TEST_CHECK_EQUAL(*run.summary.maxRecoveredHeight, 620u);
    TEST_CHECK(run.summary.duplicateHeights > 0u);
};

TEST_CASE(randomized_fault_matrix_recovery_matches_expected_and_is_idempotent) {
    constexpr unsigned kBaseFloor = 700u;
    constexpr unsigned kTip = 789u;
    constexpr int kFiles = 5;
    constexpr int kIters = 48;
    std::mt19937_64 prng(0xC0FFEEULL);

    for (int iter = 0; iter < kIters; ++iter) {
        QTemporaryDir tmp;
        TEST_CHECK(tmp.isValid());
        QDir dir(tmp.path());

        std::vector<QString> filePaths;
        filePaths.reserve(kFiles);
        std::vector<std::vector<unsigned>> fileHeights(kFiles);
        for (int i = 0; i < kFiles; ++i) {
            filePaths.push_back(dir.filePath(QStringLiteral("segment-shard-%1.paseg").arg(i, 2, 10, QLatin1Char('0'))));
        }

        // Base contiguous dataset, sharded by height modulo file-count.
        for (unsigned h = kBaseFloor; h <= kTip; ++h) {
            fileHeights[size_t(h % kFiles)].push_back(h);
        }

        // Add random overlap/duplication across shards to mimic shard-count changes and restarts.
        for (unsigned h = kBaseFloor; h <= kTip; ++h) {
            if ((prng() % 100u) < 18u) { // 18% duplicated into a second random shard
                const size_t shard = size_t(prng() % kFiles);
                fileHeights[shard].push_back(h);
            }
        }

        for (int i = 0; i < kFiles; ++i) {
            std::sort(fileHeights[i].begin(), fileHeights[i].end());
            appendFrames(filePaths[i], fileHeights[i]);
        }

        std::vector<size_t> expectedCutoffs;
        expectedCutoffs.reserve(kFiles);
        for (int i = 0; i < kFiles; ++i)
            expectedCutoffs.push_back(fileHeights[i].size());

        // Apply randomized crash/corruption profile per file and update expected prefix accordingly.
        size_t expectedTruncatedFiles = 0;
        for (int i = 0; i < kFiles; ++i) {
            const auto mode = int(prng() % 3u); // 0=clean, 1=partial tail, 2=mid-stream corruption
            if (mode == 1) {
                appendTruncatedFrameTail(filePaths[i], unsigned(kTip + 1u + unsigned(i)), 5 + int(prng() % 12u));
                ++expectedTruncatedFiles;
                continue;
            }
            if (mode == 2 && !fileHeights[i].empty()) {
                const size_t badIdx = size_t(prng() % fileHeights[i].size());
                corruptFramePayloadByte(filePaths[i], badIdx);
                ++expectedTruncatedFiles;
                expectedCutoffs[size_t(i)] = std::min(expectedCutoffs[size_t(i)], badIdx);
            }
        }

        std::vector<unsigned> expectedRecovered;
        for (int i = 0; i < kFiles; ++i)
            expectedRecovered.insert(expectedRecovered.end(), fileHeights[i].begin(), fileHeights[i].begin() + qlonglong(expectedCutoffs[size_t(i)]));

        auto sortVec = [](std::vector<unsigned> v) {
            std::sort(v.begin(), v.end());
            return v;
        };

        const auto firstRun = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(firstRun.failedFiles, size_t(0));
        TEST_CHECK(firstRun.truncatedFiles == expectedTruncatedFiles);
        TEST_CHECK_EQUAL(sortVec(firstRun.recoveredHeights), sortVec(expectedRecovered));

        const auto secondRun = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(secondRun.failedFiles, size_t(0));
        TEST_CHECK_EQUAL(secondRun.truncatedFiles, size_t(0));
        TEST_CHECK_EQUAL(sortVec(secondRun.recoveredHeights), sortVec(expectedRecovered));
        TEST_CHECK_EQUAL(secondRun.summary.checkpoint, firstRun.summary.checkpoint);
        TEST_CHECK_EQUAL(secondRun.summary.firstGapHeight, firstRun.summary.firstGapHeight);
    }
};

TEST_CASE(live_like_restart_cycles_with_shard_reconfig_and_tail_crashes) {
    constexpr unsigned kBaseFloor = 900u;
    constexpr unsigned kTip = 1099u;
    std::mt19937_64 prng(0xBADC0FFEEULL);

    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    QDir dir(tmp.path());

    unsigned expectedCheckpoint = kBaseFloor - 1u;
    size_t cycle = 0;
    while (expectedCheckpoint < kTip) {
        ++cycle;
        const size_t shardCount = size_t(2u + (prng() % 9u)); // 2..10
        const unsigned burstDelta = unsigned(18u + (prng() % 37u)); // 18..54
        const unsigned burstEnd = std::min(kTip, expectedCheckpoint + burstDelta);

        // Simulate active capture run using a (possibly new) shard mapping.
        for (unsigned h = expectedCheckpoint + 1u; h <= burstEnd; ++h)
            appendHeightToShard(dir, size_t(h % shardCount), h);

        // Add overlap duplicates from already-captured range to mimic replay/shard-count changes.
        if (burstEnd >= kBaseFloor) {
            const unsigned span = burstEnd - kBaseFloor + 1u;
            for (int i = 0; i < 12; ++i) {
                const unsigned h = kBaseFloor + unsigned(prng() % span);
                appendHeightToShard(dir, size_t(prng() % shardCount), h);
            }
        }

        // Simulate abrupt crash mid-frame write above current capture frontier.
        const auto poisonShard = size_t(prng() % shardCount);
        const unsigned poisonHeight = kTip + 1000u + unsigned(cycle);
        appendTruncatedFrameTail(shardPath(dir, poisonShard), poisonHeight, 3 + int(prng() % 18u));

        const auto first = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(first.failedFiles, size_t(0));
        TEST_CHECK(first.truncatedFiles >= size_t(1));
        TEST_CHECK(first.summary.checkpoint.has_value());
        TEST_CHECK_EQUAL(*first.summary.checkpoint, burstEnd);

        const auto second = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(second.failedFiles, size_t(0));
        TEST_CHECK_EQUAL(second.truncatedFiles, size_t(0));
        TEST_CHECK(second.summary.checkpoint.has_value());
        TEST_CHECK_EQUAL(*second.summary.checkpoint, burstEnd);
        TEST_CHECK_EQUAL(second.summary.checkpoint, first.summary.checkpoint);

        expectedCheckpoint = burstEnd;
    }

    const auto finalRun = replaySummaryFromDir(tmp.path(), kBaseFloor);
    TEST_CHECK(finalRun.summary.checkpoint.has_value());
    TEST_CHECK_EQUAL(*finalRun.summary.checkpoint, kTip);
    TEST_CHECK_EQUAL(finalRun.failedFiles, size_t(0));
};

TEST_CASE(multithreaded_live_capture_abort_cycles_recover_durable_prefix) {
    constexpr unsigned kBaseFloor = 2000u;
    constexpr unsigned kTip = 2239u;
    constexpr size_t kShardCount = 8u;
    constexpr size_t kMaxCycles = 24u;
    std::mt19937_64 masterPrng(0xA11CEB00B5ULL);

    QTemporaryDir tmp;
    TEST_CHECK(tmp.isValid());
    QDir dir(tmp.path());

    std::vector<std::vector<unsigned>> shardHeights(kShardCount);
    for (unsigned h = kBaseFloor; h <= kTip; ++h)
        shardHeights[size_t(h % kShardCount)].push_back(h);
    std::vector<size_t> shardPos(kShardCount, 0u);

    std::vector<unsigned> committedHeights;
    committedHeights.reserve(size_t(kTip - kBaseFloor + 1u) * 2u);
    std::mutex committedMut;
    std::optional<unsigned> prevCheckpoint;

    for (size_t cycle = 0; cycle < kMaxCycles; ++cycle) {
        size_t remaining = 0u;
        for (size_t s = 0; s < kShardCount; ++s)
            remaining += (shardHeights[s].size() - shardPos[s]);
        if (!remaining)
            break;

        const bool crashCycle = remaining > 24u;
        const size_t stopAfter = crashCycle ? size_t(6u + (masterPrng() % std::min<size_t>(remaining - 1u, 60u)))
                                            : std::numeric_limits<size_t>::max();

        std::atomic<bool> abort{false};
        std::atomic<size_t> commitCounter{0u};
        std::vector<std::thread> workers;
        workers.reserve(kShardCount);

        for (size_t shard = 0; shard < kShardCount; ++shard) {
            workers.emplace_back([&, shard]() {
                std::mt19937_64 prng(0xC0DEC0DEULL ^ (quint64(cycle) << 16) ^ quint64(shard));
                const auto path = shardPath(dir, shard);
                size_t &posRef = shardPos[shard];

                QFile file(path);
                if (!file.open(QIODevice::ReadWrite | QIODevice::Append))
                    throw std::runtime_error(QString("Unable to open shard file in live test: %1").arg(path).toStdString());

                while (posRef < shardHeights[shard].size()) {
                    if (abort.load(std::memory_order_relaxed))
                        break;

                    const unsigned h = shardHeights[shard][posRef];
                    const auto frame = Controller::buildPhaseATestFrame(h);
                    if (file.write(frame) != frame.size())
                        throw std::runtime_error(QString("Unable to append frame in live test: %1").arg(path).toStdString());
                    ++posRef;

                    {
                        std::lock_guard g(committedMut);
                        committedHeights.push_back(h);
                        if ((prng() % 10u) == 0u)
                            committedHeights.push_back(h); // duplicate overlap like shard-generation churn
                    }
                    if ((prng() % 10u) == 0u && file.write(frame) != frame.size())
                        throw std::runtime_error(QString("Unable to append duplicate frame in live test: %1").arg(path).toStdString());

                    const auto c = commitCounter.fetch_add(1u, std::memory_order_relaxed) + 1u;
                    if (c >= stopAfter) {
                        abort.store(true, std::memory_order_relaxed);
                        break;
                    }
                }

                // Simulate abrupt stop during an in-flight frame on crash cycles.
                if (abort.load(std::memory_order_relaxed) && posRef < shardHeights[shard].size()) {
                    const auto frame = Controller::buildPhaseATestFrame(shardHeights[shard][posRef]);
                    const int n = std::max(1, int(prng() % quint64(frame.size() - 1u)));
                    if (file.write(frame.constData(), n) != n)
                        throw std::runtime_error(QString("Unable to append partial frame in live test: %1").arg(path).toStdString());
                }
            });
        }
        for (auto &th : workers)
            th.join();

        std::vector<unsigned> expected;
        {
            std::lock_guard g(committedMut);
            expected = committedHeights;
        }
        const auto expectedSummary = Controller::computePhaseARecoveryCheckpoint(expected, kBaseFloor);

        const auto first = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(first.failedFiles, size_t(0));
        TEST_CHECK_EQUAL(first.summary.checkpoint, expectedSummary.checkpoint);
        TEST_CHECK_EQUAL(first.summary.firstGapHeight, expectedSummary.firstGapHeight);

        const auto second = replaySummaryFromDir(tmp.path(), kBaseFloor);
        TEST_CHECK_EQUAL(second.failedFiles, size_t(0));
        TEST_CHECK_EQUAL(second.truncatedFiles, size_t(0));
        TEST_CHECK_EQUAL(second.summary.checkpoint, first.summary.checkpoint);
        TEST_CHECK_EQUAL(second.summary.firstGapHeight, first.summary.firstGapHeight);
        if (second.summary.checkpoint.has_value()) {
            if (prevCheckpoint.has_value())
                TEST_CHECK(*second.summary.checkpoint >= *prevCheckpoint);
            prevCheckpoint = second.summary.checkpoint;
        }
    }

    const auto final = replaySummaryFromDir(tmp.path(), kBaseFloor);
    TEST_CHECK_EQUAL(final.failedFiles, size_t(0));
    TEST_CHECK(final.summary.checkpoint.has_value());
    TEST_CHECK_EQUAL(*final.summary.checkpoint, kTip);
};

TEST_SUITE_END()
