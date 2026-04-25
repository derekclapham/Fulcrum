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
#include "App.h"
#include "BlockProc.h"
#include "BTC.h"
#include "Controller.h"
#include "Controller/SynchDSPsTask.h"
#include "Controller/SynchMempoolTask.h"
#include "CoTask.h"
#include "CoreUtxoSetReader.h"
#include "FastHistoryIndexBuilder.h"
#include "Mempool.h"
#include "PhaseADerived.h"
#include "PhaseASegmentReader.h"
#include "PhaseCProgressManifest.h"
#include "SubsMgr.h"
#include "ThreadPool.h"
#include "ZmqSubNotifier.h"

#include "bitcoin/amount.h"
#include "bitcoin/crypto/common.h"  // ReadLE32
#include "bitcoin/transaction.h"
#include "robin_hood/robin_hood.h"

#include <QDateTime>
#include <QDir>
#include <QDataStream>
#include <QUuid>
#include <QFile>
#include <QFileInfo>
#include <QJsonDocument>
#include <QJsonParseError>
#include <QRegularExpression>
#include <QCoreApplication>
#include <QSaveFile>
#include <QSet>
#include <QTimeZone>
#include <QTimer>

#include <algorithm>
#include <array>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstring>
#include <functional>
#include <ios>
#include <iterator>
#include <list>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <tuple>
#include <type_traits>
#include <unordered_set>

namespace {
constexpr int kPhaseManifestSchemaVersion = 1;
const QString kPhaseManifestFileName = QStringLiteral("phase_manifest.json");
const QString kPhaseBManifestFileName = QStringLiteral("phase_b_manifest.json");
const QString kPhaseCManifestFileName = QStringLiteral("phase_c_manifest.json");
const QString kPhaseADerivedFileName = QStringLiteral("phase_a_derived.bin");
const QString kPhaseCProgressManifestFileName = QStringLiteral("phase_c_progress_manifest.json");
const QString kPhaseASegmentDirName = QStringLiteral("phase_a_segments");
const QString kPhaseASegmentFilePattern = QStringLiteral("segment-*.paseg");
const QString kPhaseAShardFilePattern = QStringLiteral("segment-shard-*.paseg");
const QString kPhaseBRunDirName = QStringLiteral("phase_b_runs");
const QString kPhaseBRunFilePattern = QStringLiteral("run-shard-*-*.pbrun");
const QString kPhaseBMergedDirName = QStringLiteral("phase_b_merged");
const QString kPhaseBMergedFilePattern = QStringLiteral("merged-shard-*.pbmrun");
const QString kPhaseBRunManifestFileName = QStringLiteral("phase_b_run_manifest.json");
const QString kPhaseBMergeManifestFileName = QStringLiteral("phase_b_merge_manifest.json");
const QString kPhaseBIngestManifestFileName = QStringLiteral("phase_b_ingest_manifest.json");
const QString kPhaseManifestStateBootstrap = QStringLiteral("BOOTSTRAP");
const QString kPhaseManifestStateRunning = QStringLiteral("A_RUNNING");
const QString kPhaseManifestStateReady = QStringLiteral("PHASE_A_READY");
const QString kPhaseManifestStateBBootstrap = QStringLiteral("B_BOOTSTRAP");
const QString kPhaseManifestStateBRunning = QStringLiteral("B_RUNNING");
const QString kPhaseManifestStateBPartial = QStringLiteral("PHASE_B_PARTIAL");
const QString kPhaseManifestStateBReady = QStringLiteral("PHASE_B_READY");
const QString kPhaseManifestStateCBootstrap = QStringLiteral("C_BOOTSTRAP");
const QString kPhaseManifestStateCRunning = QStringLiteral("C_RUNNING");
const QString kPhaseManifestStateCReady = QStringLiteral("PHASE_C_READY");

QString formatBlockDateSuffix(const Storage *storage, const unsigned height)
{
    if (!storage)
        return {};
    const auto hdr = storage->headerForHeight(height);
    if (!hdr.has_value() || hdr->size() < BTC::GetBlockHeaderSize())
        return {};
    constexpr int kHeaderTimeOffset = 68;
    const auto *bytes = reinterpret_cast<const uint8_t *>(hdr->constData());
    const auto blockTimeUnix = bitcoin::ReadLE32(bytes + kHeaderTimeOffset);
    const auto blockTs = QDateTime::fromSecsSinceEpoch(qint64(blockTimeUnix), QTimeZone::UTC);
    if (!blockTs.isValid())
        return {};
    return QStringLiteral(" [Blk: %1]").arg(blockTs.toString(QStringLiteral("yyyy-MM-dd HH:mm:ss")));
}
constexpr unsigned kPhaseManifestCheckpointInterval = 1000;
constexpr quint32 kPhaseAFrameMagic = 0x50414631u; // "PAF1"
constexpr quint32 kPhaseAFrameVersion = 1u;
constexpr quint64 kPhaseAFlushEveryBytes = 16ull * 1024ull * 1024ull; // 16 MiB
constexpr quint64 kPhaseASegmentMaxBytes = 512ull * 1024ull * 1024ull; // 512 MiB per segment
constexpr unsigned kPhaseAAdaptiveBacklogCapHighPressure = 96u;
constexpr unsigned kPhaseAAdaptiveBacklogCapMediumPressure = 160u;
constexpr unsigned kPhaseAAdaptiveExtraThrottleHighPressureMsec = 40u;
constexpr unsigned kPhaseAAdaptiveExtraThrottleMediumPressureMsec = 20u;
constexpr unsigned kPhaseAAdaptiveAdjustEveryNCompletions = 64u;
constexpr int kPhaseAFastCaptureAutoShardCap = 16;
constexpr quint32 kPhaseBRunFileMagic = 0x50425231u; // "PBR1"
constexpr quint32 kPhaseBRunFileVersion = 1u;
constexpr quint32 kPhaseBMergedFileMagic = 0x50424D31u; // "PBM1"
constexpr quint32 kPhaseBMergedFileVersion = 1u;
const QString inconsistentStateSorry("\n\nThe database is now likely in an inconsistent state. "
                                     "To recover, you will need to delete the datadir and do a full resynch. "
                                     "Sorry!\n");

bool shutdownRequested(const std::atomic_bool *stopFlagPtr = nullptr)
{
    if (stopFlagPtr && stopFlagPtr->load(std::memory_order_relaxed))
        return true;
    if (const auto *a = App::globalInstance(); a && a->signalsCaught() > 0)
        return true;
    return false;
}

struct PhaseASegmentFootprint {
    quint64 fileCount = 0u;
    quint64 totalBytes = 0u;
    qint64 maxMtimeUtcSecs = 0;

    constexpr bool operator==(const PhaseASegmentFootprint &o) const noexcept
    {
        return fileCount == o.fileCount
               && totalBytes == o.totalBytes
               && maxMtimeUtcSecs == o.maxMtimeUtcSecs;
    }
};

std::optional<PhaseASegmentFootprint> computePhaseASegmentFootprint(const QString &segDirPath)
{
    QDir segDir(segDirPath);
    if (!segDir.exists())
        return std::nullopt;

    QStringList files = segDir.entryList({kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, QDir::Files, QDir::Name);
    files.removeDuplicates();
    if (files.isEmpty())
        return std::nullopt;

    PhaseASegmentFootprint fp;
    for (const auto &name : files) {
        const QFileInfo fi(segDir.filePath(name));
        if (!fi.exists() || !fi.isFile())
            continue;
        ++fp.fileCount;
        fp.totalBytes += quint64(std::max<qint64>(0, fi.size()));
        const auto mtime = fi.lastModified().toSecsSinceEpoch();
        if (mtime > fp.maxMtimeUtcSecs)
            fp.maxMtimeUtcSecs = mtime;
    }
    if (!fp.fileCount)
        return std::nullopt;
    return fp;
}

std::optional<PhaseASegmentFootprint> phaseASegmentFootprintFromVariantMap(const QVariantMap &m)
{
    bool okFiles = false, okBytes = false, okMtime = false;
    const auto files = m.value("phase_a_segments_file_count").toULongLong(&okFiles);
    const auto bytes = m.value("phase_a_segments_total_bytes").toULongLong(&okBytes);
    const auto mtime = m.value("phase_a_segments_max_mtime_utc").toLongLong(&okMtime);
    if (!okFiles || !okBytes || !okMtime || files == 0)
        return std::nullopt;
    PhaseASegmentFootprint fp;
    fp.fileCount = files;
    fp.totalBytes = bytes;
    fp.maxMtimeUtcSecs = mtime;
    return fp;
}

QVariantMap readJsonVariantMapFromPath(const QString &path)
{
    QFile file(path);
    if (!file.exists() || !file.open(QIODevice::ReadOnly))
        return {};
    QJsonParseError err;
    const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
    if (err.error != QJsonParseError::NoError || !doc.isObject())
        return {};
    return doc.object().toVariantMap();
}

QString formatPhaseASegmentFootprint(const PhaseASegmentFootprint &fp)
{
    const auto ts = QDateTime::fromSecsSinceEpoch(fp.maxMtimeUtcSecs, QTimeZone::UTC).toString(Qt::ISODate);
    return QString("files=%1, bytes=%2, max_mtime_utc=%3")
        .arg(qulonglong(fp.fileCount))
        .arg(qulonglong(fp.totalBytes))
        .arg(ts);
}

std::optional<quint32> parsePhaseASegmentIndex(const QString &fileName)
{
    static const QRegularExpression re(QStringLiteral("^segment-(\\d+)\\.paseg$"));
    const auto m = re.match(fileName);
    if (!m.hasMatch())
        return std::nullopt;
    bool ok = false;
    const auto idx = m.capturedView(1).toUInt(&ok);
    if (!ok || idx == 0)
        return std::nullopt;
    return idx;
}

struct PhaseBRunRecord {
    quint32 height = 0;
    std::array<char, 32> txhash{};
};

std::optional<size_t> parsePhaseBRunShardIndex(const QString &fileName)
{
    static const QRegularExpression re(QStringLiteral("^run-shard-(\\d+)-\\d+\\.pbrun$"));
    const auto m = re.match(fileName);
    if (!m.hasMatch())
        return std::nullopt;
    bool ok = false;
    const auto idx = m.capturedView(1).toULongLong(&ok);
    if (!ok || idx > std::numeric_limits<size_t>::max())
        return std::nullopt;
    return size_t(idx);
}

std::optional<std::pair<size_t, size_t>> parsePhaseBRunShardAndIndex(const QString &fileName)
{
    static const QRegularExpression re(QStringLiteral("^run-shard-(\\d+)-(\\d+)\\.pbrun$"));
    const auto m = re.match(fileName);
    if (!m.hasMatch())
        return std::nullopt;
    bool okS = false, okI = false;
    const auto s = m.capturedView(1).toULongLong(&okS);
    const auto i = m.capturedView(2).toULongLong(&okI);
    if (!okS || !okI || s > std::numeric_limits<size_t>::max() || i > std::numeric_limits<size_t>::max())
        return std::nullopt;
    return std::make_pair(size_t(s), size_t(i));
}

std::optional<size_t> parsePhaseBMergedShardIndex(const QString &fileName)
{
    static const QRegularExpression re(QStringLiteral("^merged-shard-(\\d+)\\.pbmrun$"));
    const auto m = re.match(fileName);
    if (!m.hasMatch())
        return std::nullopt;
    bool ok = false;
    const auto idx = m.capturedView(1).toULongLong(&ok);
    if (!ok || idx > std::numeric_limits<size_t>::max())
        return std::nullopt;
    return size_t(idx);
}

int comparePhaseBRunRecord(const PhaseBRunRecord &a, const PhaseBRunRecord &b)
{
    const auto cmp = std::memcmp(a.txhash.data(), b.txhash.data(), a.txhash.size());
    if (cmp != 0)
        return cmp;
    if (a.height < b.height)
        return -1;
    if (a.height > b.height)
        return 1;
    return 0;
}

class PhaseBRunReader
{
public:
    bool open(const QString &path, const quint32 expectedMagic = kPhaseBRunFileMagic,
              const quint32 expectedVersion = kPhaseBRunFileVersion)
    {
        file.setFileName(path);
        if (!file.open(QIODevice::ReadOnly))
            return false;
        ds.setDevice(&file);
        ds.setByteOrder(QDataStream::LittleEndian);
        quint32 magic = 0, version = 0;
        ds >> magic >> version >> remaining;
        if (ds.status() != QDataStream::Ok || magic != expectedMagic || version != expectedVersion)
            return false;
        return readNext();
    }

    bool hasCurrent() const { return currentValid; }
    const PhaseBRunRecord &current() const { return rec; }

    bool advance() { return readNext(); }

private:
    bool readNext()
    {
        if (remaining == 0) {
            currentValid = false;
            return true;
        }
        ds >> rec.height;
        if (ds.status() != QDataStream::Ok) {
            currentValid = false;
            return false;
        }
        if (file.read(rec.txhash.data(), qint64(rec.txhash.size())) != qint64(rec.txhash.size())) {
            currentValid = false;
            return false;
        }
        --remaining;
        currentValid = true;
        return true;
    }

    QFile file;
    QDataStream ds;
    quint64 remaining = 0;
    PhaseBRunRecord rec{};
    bool currentValid = false;
};

quint32 crc32_ieee(const char *data, const size_t len)
{
    static quint32 table[256]{};
    static bool init = false;
    if (!init) {
        for (quint32 i = 0; i < 256; ++i) {
            quint32 c = i;
            for (int j = 0; j < 8; ++j)
                c = (c & 1u) ? (0xEDB88320u ^ (c >> 1u)) : (c >> 1u);
            table[i] = c;
        }
        init = true;
    }
    quint32 c = 0xFFFFFFFFu;
    for (size_t i = 0; i < len; ++i)
        c = table[(c ^ quint8(data[i])) & 0xFFu] ^ (c >> 8u);
    return c ^ 0xFFFFFFFFu;
}

QByteArray buildPhaseAFramePayload(const unsigned height, const size_t sizeBytes, const size_t estimatedSizeBytes,
                                   const size_t nTx, const size_t nIns, const size_t nOuts, const size_t nSH,
                                   const QByteArray &blockHash, const QByteArray &headerSer,
                                   const std::vector<QByteArray> &txHashes)
{
    QByteArray payload;
    payload.reserve(256 + int(txHashes.size()) * 32);
    QDataStream ds(&payload, QIODevice::WriteOnly);
    ds.setByteOrder(QDataStream::LittleEndian);
    ds << quint32(kPhaseAFrameVersion);
    ds << quint64(height);
    ds << quint64(sizeBytes);
    ds << quint64(estimatedSizeBytes);
    ds << quint32(nTx);
    ds << quint32(nIns);
    ds << quint32(nOuts);
    ds << quint32(nSH);
    ds << quint32(headerSer.size());
    ds.writeRawData(blockHash.constData(), blockHash.size());
    ds.writeRawData(headerSer.constData(), headerSer.size());
    // Include tx hashes so later phases can at least rebuild coarse boundaries without querying bitcoind.
    for (const auto &txHash : txHashes)
        ds.writeRawData(txHash.constData(), txHash.size());
    return payload;
}

QByteArray buildPhaseAFramePayload(const PreProcessedBlock &ppb)
{
    QByteArray headerSer = BTC::Serialize(ppb.header);
    std::vector<QByteArray> txHashes;
    txHashes.reserve(ppb.txInfos.size());
    for (const auto &txi : ppb.txInfos)
        txHashes.push_back(txi.hash);
    return buildPhaseAFramePayload(ppb.height, ppb.sizeBytes, ppb.estimatedThisSizeBytes, ppb.txInfos.size(),
                                   ppb.inputs.size(), ppb.outputs.size(), ppb.hashXAggregated.size(), ppb.hash,
                                   headerSer, txHashes);
}

QByteArray buildPhaseAFrameFromPayload(const QByteArray &payload)
{
    const quint32 payloadSize = quint32(payload.size());
    const quint32 payloadCrc = crc32_ieee(payload.constData(), payload.size());
    QByteArray frame;
    frame.reserve(16 + payload.size());
    QDataStream ds(&frame, QIODevice::WriteOnly);
    ds.setByteOrder(QDataStream::LittleEndian);
    ds << quint32(kPhaseAFrameMagic);
    ds << quint32(payloadSize);
    ds << quint32(payloadCrc);
    ds << quint32(kPhaseAFrameVersion);
    frame.append(payload);
    return frame;
}

QByteArray buildPhaseAFrame(const PreProcessedBlock &ppb)
{
    return buildPhaseAFrameFromPayload(buildPhaseAFramePayload(ppb));
}

bool buildPhaseAFrameFromRawBlock(const Controller::PhaseABlockData &rawBlockData, const bool allowSegWit,
                                  const bool allowMimble, const bool allowCashTokens, QByteArray *frameOut,
                                  size_t *nTxOut, size_t *nInsOut, size_t *nOutsOut, size_t *nSHOut,
                                  std::optional<quint32> *blockTimeUnixOut = nullptr)
{
    if (!frameOut)
        return false;
    const int headerSize = BTC::GetBlockHeaderSize();
    if (rawBlockData.rawBlock.size() < headerSize)
        return false;

    const auto cblock = BTC::Deserialize<bitcoin::CBlock>(rawBlockData.rawBlock, 0, allowSegWit, allowMimble,
                                                          allowCashTokens,
                                                          allowMimble /* throw if junk at end if Litecoin */);
    // Reuse thread-local containers to avoid repeated heap churn on the hot Phase A decode/pack path.
    struct PhaseAFrameScratch {
        std::vector<QByteArray> txHashes;
    };
    thread_local PhaseAFrameScratch scratch;

    size_t nTx = cblock.vtx.size(), nIns = 0u, nOuts = 0u;
    scratch.txHashes.clear();
    scratch.txHashes.reserve(nTx);
    for (const auto &tx : cblock.vtx) {
        nIns += tx->vin.size();
        nOuts += tx->vout.size();
        scratch.txHashes.push_back(BTC::Hash2ByteArrayRev(tx->GetHash()));
    }

    const QByteArray payload = buildPhaseAFramePayload(
        unsigned(rawBlockData.height), rawBlockData.rawBlockSizeBytes, rawBlockData.rawBlockSizeBytes,
        nTx, nIns, nOuts, 0u /* Phase A raw path defers address/script-hash indexing to later phases */,
        rawBlockData.hash, rawBlockData.rawBlock.left(headerSize), scratch.txHashes
    );
    *frameOut = buildPhaseAFrameFromPayload(payload);
    if (nTxOut) *nTxOut = nTx;
    if (nInsOut) *nInsOut = nIns;
    if (nOutsOut) *nOutsOut = nOuts;
    if (nSHOut) *nSHOut = 0u;
    if (blockTimeUnixOut) *blockTimeUnixOut = quint32(cblock.nTime);
    return true;
}

QByteArray buildPhaseATestFrame(const unsigned height)
{
    QByteArray payload;
    payload.reserve(int(sizeof(quint32) + sizeof(quint64)));
    QDataStream ps(&payload, QIODevice::WriteOnly);
    ps.setByteOrder(QDataStream::LittleEndian);
    ps << quint32(kPhaseAFrameVersion);
    ps << quint64(height);

    const quint32 payloadSize = quint32(payload.size());
    const quint32 payloadCrc = crc32_ieee(payload.constData(), payload.size());
    QByteArray frame;
    frame.reserve(16 + payload.size());
    QDataStream ds(&frame, QIODevice::WriteOnly);
    ds.setByteOrder(QDataStream::LittleEndian);
    ds << quint32(kPhaseAFrameMagic);
    ds << quint32(payloadSize);
    ds << quint32(payloadCrc);
    ds << quint32(kPhaseAFrameVersion);
    frame.append(payload);
    return frame;
}

struct PhaseAFrameRecoverStats {
    bool ok = true;
    bool truncated = false;
    bool aborted = false;
    quint64 validBytes = 0;
    quint64 validFrames = 0;
};

using PhaseARecoverProgressFn = std::function<void(const QString &path, quint64 doneBytes, quint64 totalBytes,
                                                    quint64 validFrames)>;
using PhaseARecoverAbortFn = std::function<bool()>;
using PhaseARecoverFrameMetaFn = std::function<void(unsigned height, quint32 nTx)>;
using PhaseARecoverPayloadFn = std::function<void(const QByteArray &payload)>;

struct PhaseAFrameMeta {
    unsigned height = 0u;
    quint32 nTx = 0u;
};

std::optional<PhaseAFrameMeta> parsePhaseAFrameMeta(const QByteArray &payload)
{
    if (payload.size() < int(sizeof(quint32) + sizeof(quint64)))
        return std::nullopt;
    QDataStream ps(payload);
    ps.setByteOrder(QDataStream::LittleEndian);
    quint32 payloadVersion = 0;
    quint64 height = 0;
    ps >> payloadVersion >> height;
    if (payloadVersion != kPhaseAFrameVersion || height > std::numeric_limits<unsigned>::max())
        return std::nullopt;
    PhaseAFrameMeta out;
    out.height = unsigned(height);

    // Legacy/minimal test payloads may contain only version+height, so parse nTx only when available.
    constexpr int kNeedForTxCount = int(sizeof(quint32) + sizeof(quint64)
                                        + sizeof(quint64) + sizeof(quint64) + sizeof(quint32));
    if (payload.size() >= kNeedForTxCount) {
        quint64 sizeBytes = 0, estSizeBytes = 0;
        quint32 nTx = 0;
        ps >> sizeBytes >> estSizeBytes >> nTx;
        if (ps.status() == QDataStream::Ok)
            out.nTx = nTx;
    }
    return out;
}

bool parsePhaseAFrameTxHashes(const QByteArray &payload, unsigned *heightOut, std::vector<QByteArray> *txHashesOut)
{
    if (!heightOut || !txHashesOut)
        return false;
    constexpr qint64 kMin = qint64(sizeof(quint32) + sizeof(quint64)
                                   + sizeof(quint64) + sizeof(quint64)
                                   + sizeof(quint32) * 5);
    if (payload.size() < kMin)
        return false;
    QDataStream ps(payload);
    ps.setByteOrder(QDataStream::LittleEndian);
    quint32 payloadVersion = 0, nTx = 0, nIns = 0, nOuts = 0, nSH = 0, headerLen = 0;
    quint64 height = 0, sizeBytes = 0, estSizeBytes = 0;
    ps >> payloadVersion >> height >> sizeBytes >> estSizeBytes
       >> nTx >> nIns >> nOuts >> nSH >> headerLen;
    Q_UNUSED(sizeBytes);
    Q_UNUSED(estSizeBytes);
    Q_UNUSED(nIns);
    Q_UNUSED(nOuts);
    Q_UNUSED(nSH);
    if (ps.status() != QDataStream::Ok || payloadVersion != kPhaseAFrameVersion
        || height > std::numeric_limits<unsigned>::max()) {
        return false;
    }

    constexpr qint64 kPrefix = qint64(sizeof(quint32) + sizeof(quint64)
                                      + sizeof(quint64) + sizeof(quint64)
                                      + sizeof(quint32) * 5);
    constexpr qint64 kBlockHashBytes = 32;
    constexpr qint64 kTxHashBytes = 32;
    const qint64 need = kPrefix + kBlockHashBytes + qint64(headerLen) + (qint64(nTx) * kTxHashBytes);
    if (payload.size() < need)
        return false;

    const char *ptr = payload.constData() + kPrefix + kBlockHashBytes + qint64(headerLen);
    txHashesOut->clear();
    txHashesOut->reserve(nTx);
    for (quint32 i = 0; i < nTx; ++i) {
        txHashesOut->emplace_back(ptr, int(kTxHashBytes));
        ptr += kTxHashBytes;
    }
    *heightOut = unsigned(height);
    return true;
}

PhaseAFrameRecoverStats recoverPhaseAFrameFile(const QString &path, std::vector<unsigned> *heightsOut = nullptr,
                                               const PhaseARecoverProgressFn &progressFn = {},
                                               const PhaseARecoverAbortFn &abortFn = {},
                                               const PhaseARecoverFrameMetaFn &frameMetaFn = {},
                                               const PhaseARecoverPayloadFn &payloadFn = {})
{
    PhaseAFrameRecoverStats stats;
    QFile file(path);
    if (!file.exists())
        return stats;
    if (!file.open(QIODevice::ReadWrite)) {
        Warning() << "Unable to open Phase A frame file for recovery: " << file.fileName() << ": " << file.errorString();
        stats.ok = false;
        return stats;
    }

    const qint64 sz = file.size();
    qint64 validEnd = 0;
    constexpr qint64 frameHeaderSize = 16;
    constexpr quint32 maxPayloadSize = 64u * 1024u * 1024u; // defensive bound
    qint64 lastProgressBytes = -1;
    constexpr qint64 progressEveryBytes = 64ll * 1024ll * 1024ll; // 64 MiB
    double lastProgressTs = Util::getTimeSecs();

    while (validEnd + frameHeaderSize <= sz) {
        if (abortFn && abortFn()) {
            stats.aborted = true;
            break;
        }
        if (!file.seek(validEnd))
            break;
        const QByteArray hdr = file.read(frameHeaderSize);
        if (hdr.size() != frameHeaderSize)
            break;
        QDataStream hs(hdr);
        hs.setByteOrder(QDataStream::LittleEndian);
        quint32 magic = 0, payloadSize = 0, payloadCrc = 0, frameVersion = 0;
        hs >> magic >> payloadSize >> payloadCrc >> frameVersion;
        if (magic != kPhaseAFrameMagic || frameVersion != kPhaseAFrameVersion || payloadSize == 0 || payloadSize > maxPayloadSize)
            break;
        if (validEnd + frameHeaderSize + qint64(payloadSize) > sz)
            break;
        const QByteArray payload = file.read(qint64(payloadSize));
        if (payload.size() != int(payloadSize))
            break;
        if (crc32_ieee(payload.constData(), payload.size()) != payloadCrc)
            break;
        const auto meta = parsePhaseAFrameMeta(payload);
        if (!meta.has_value())
            break;
        if (heightsOut)
            heightsOut->push_back(meta->height);
        if (frameMetaFn)
            frameMetaFn(meta->height, meta->nTx);
        if (payloadFn)
            payloadFn(payload);
        validEnd += frameHeaderSize + qint64(payloadSize);
        ++stats.validFrames;

        if (progressFn) {
            const double now = Util::getTimeSecs();
            if (lastProgressBytes < 0
                || (validEnd - lastProgressBytes >= progressEveryBytes)
                || (now - lastProgressTs >= 2.0)) {
                lastProgressBytes = validEnd;
                lastProgressTs = now;
                progressFn(path, quint64(std::max<qint64>(0, validEnd)),
                           quint64(std::max<qint64>(0, sz)), stats.validFrames);
            }
        }
    }

    if (stats.aborted) {
        stats.validBytes = quint64(std::max<qint64>(0, validEnd));
        return stats;
    }

    if (validEnd != sz) {
        stats.truncated = true;
        if (!file.resize(validEnd)) {
            Warning() << "Failed to truncate Phase A frame file: " << file.fileName() << ": " << file.errorString();
            stats.ok = false;
            return stats;
        }
    }
    stats.validBytes = quint64(std::max<qint64>(0, validEnd));
    if (progressFn)
        progressFn(path, stats.validBytes, quint64(std::max<qint64>(0, sz)), stats.validFrames);
    return stats;
}

} // namespace


Controller::Controller(const std::shared_ptr<const Options> &o, const SSLCertMonitor *certMon)
    : Mgr(nullptr), polltimeMS(int(o->pollTimeSecs * 1e3)), options(o), sslCertMonitor(certMon)
{
    setObjectName("Controller");
    _thread.setObjectName(objectName());
}

Controller::~Controller() { DebugM(__func__); cleanup(); }

// ---- Fast-sync crash-recovery (resiliency) ------------------------------------------------
//
// A prior fast-sync attempt that crashed between `launchFastC3Builder` (which stamps the
// FAST_SYNC_IN_PROGRESS marker) and `commitFastSyncReady` (which clears it) leaves the DB in
// a half-synced state from which we cannot safely resume. Policy:
//   - On boot, if the marker is still set: auto-wipe partial state and retry once.
//   - If the retry ALSO crashes, surface a fatal operator-facing error and refuse to loop.
// The retry counter persists in a sidecar file OUTSIDE the wipe radius so it survives the
// wipe. The wipe nukes everything the pipeline would ever touch (DB, Phase A segments, phase
// manifests, partial dump files) — see `performFastSyncCrashWipe` for the exact list.
//
// Intentionally full-wipe, not surgical-partial. Phase A segments and headers DRA are shared
// writers with PhaseC-HistoryIndexBuild; one off-by-one truncation turns "retry" into "silent corruption",
// which is worse than re-doing Phase A.

QString Controller::fastSyncRetrySidecarPath() const
{
    return options->datadir + QDir::separator() + QStringLiteral(".fast_sync_retry_count");
}

int Controller::readFastSyncRetryCount() const
{
    QFile f(fastSyncRetrySidecarPath());
    if (!f.exists()) return 0;
    if (!f.open(QIODevice::ReadOnly | QIODevice::Text)) return 0;
    bool ok = false;
    const int n = QString::fromUtf8(f.readAll()).trimmed().toInt(&ok);
    return ok ? std::max(0, n) : 0;
}

bool Controller::writeFastSyncRetryCount(const int count)
{
    QSaveFile f(fastSyncRetrySidecarPath());
    if (!f.open(QIODevice::WriteOnly | QIODevice::Text)) {
        Warning() << "[crash-recovery] unable to open fast-sync retry sidecar for writing: "
                  << f.fileName() << ": " << f.errorString();
        return false;
    }
    const auto bytes = QString::number(count).toUtf8();
    if (f.write(bytes) != bytes.size() || !f.commit()) {
        Warning() << "[crash-recovery] unable to persist fast-sync retry sidecar: "
                  << f.fileName() << ": " << f.errorString();
        return false;
    }
    return true;
}

void Controller::clearFastSyncRetryCount()
{
    const QString p = fastSyncRetrySidecarPath();
    if (QFile::exists(p)) {
        if (!QFile::remove(p))
            Warning() << "[crash-recovery] could not remove retry sidecar " << p
                      << " after successful fast-sync commit. Harmless — next boot will read 0.";
    }
}

bool Controller::performFastSyncCrashWipe()
{
    const QString datadir = options->datadir;
    if (storage) {
        Log() << "[crash-recovery] closing storage before wipe...";
        storage->cleanup();
        storage.reset();
    }

    auto removeTree = [](const QString &absPath) -> bool {
        QDir d(absPath);
        if (!d.exists()) return true;
        Log() << "[crash-recovery] removing directory " << absPath;
        if (!d.removeRecursively()) {
            Warning() << "[crash-recovery] could not fully remove " << absPath;
            return false;
        }
        return true;
    };
    auto removeFile = [](const QString &absPath) -> bool {
        if (!QFile::exists(absPath)) return true;
        Log() << "[crash-recovery] removing file " << absPath;
        if (!QFile::remove(absPath)) {
            Warning() << "[crash-recovery] could not remove " << absPath;
            return false;
        }
        return true;
    };

    bool ok = true;
    // The RocksDB subdirectory — hard-coded name matches `kDBName` in Storage.cpp.
    ok &= removeTree(datadir + QDir::separator() + QStringLiteral("fulc2_db"));
    // Phase A segment frames (durable Phase A capture state).
    ok &= removeTree(datadir + QDir::separator() + kPhaseASegmentDirName);
    // Phase A derived artefact (prefix-sum + hash cache). Mirrors `.paseg`
    // state, so wipe alongside it.
    ok &= removeFile(phaseADerivedPath());
    // Phase manifests — these mirror DB state so wipe alongside the DB for consistency.
    ok &= removeFile(phaseAManifestPath());
    ok &= removeFile(phaseBManifestPath());
    ok &= removeFile(phaseCManifestPath());
    // Phase C progress manifest (resumability checkpoint) — same reasoning.
    ok &= removeFile(phaseCProgressManifestPath());
    // Partial fast-sync dump. Only the .partial; leave any completed utxo.dat alone — operator
    // may want to keep it (though we'll happily regenerate it on retry).
    if (!options->fastsyncDumpDir.isEmpty()) {
        ok &= removeFile(options->fastsyncDumpDir + QDir::separator()
                         + QStringLiteral("utxo.dat.partial"));
    }
    return ok;
}

// ---- Progressive-mode artifact cleanup ----------------------------------------------------
//
// Progressive boot generates a few GiB of intermediate build artifacts under the datadir:
//   - phase_a_segments/   (shard-written raw-block frames)
//   - phase_b_runs/       (intermediate txhash runs pre-merge)
//   - phase_b_merged/     (merged per-shard run files, pre-bulk-ingest)
//   - {fastsync_dump_dir}/utxo.dat  (the dumptxoutset snapshot)
// These are consumed at specific pipeline boundaries. Past those boundaries nothing reads
// them, and on mainnet they can be tens of GiB — so we delete by default. Operators who want
// to retain them (for forensics, debugging, or sharing the snapshot) can set the `keep_*`
// options in config.
//
// Deletion boundaries:
//   - AFTER PHASE_B_READY: phase_b_runs/, phase_b_merged/, + Phase B run/merge manifests.
//     Bulk-ingest has already consumed these. Preserving them buys nothing for either
//     correctness or recovery (crash recovery full-wipes everything anyway).
//   - AFTER PHASE_C_READY: phase_a_segments/, utxo.dat. PhaseC-HistoryIndexBuild's pre-pass needed segments
//     during Phase C; utxo.dat was consumed by PhaseC-UtxoBulkLoad's bulk UTXO load.
//
// Both helpers are idempotent and log-only on per-file failure (don't throw / abort the run).

// Clear all files matching the given name-filter patterns in `absDirPath`, then try rmdir.
// Uses explicit per-file QFile::remove + QDir::rmdir in preference to QDir::removeRecursively
// because the latter's iterator is unreliable under Docker Desktop's fakeowner FS and similar
// bind-mount translation layers — on a 700+-entry directory we observed it bailing mid-iterate
// and leaving most files in place. Explicit iteration is slower but deterministic.
//
// Returns true iff every entry in the dir matched ONE of the patterns AND every remove
// succeeded AND the dir itself was rmdir'd (or was already absent).
static bool removeDirByPattern(const QString &absDirPath, const QStringList &namePatterns,
                               const QString &logTag)
{
    QDir d(absDirPath);
    if (!d.exists()) return true;

    const auto all = d.entryInfoList(QDir::Files | QDir::NoDotAndDotDot | QDir::System | QDir::Hidden);
    const auto matching = d.entryInfoList(namePatterns, QDir::Files | QDir::NoDotAndDotDot);

    bool ok = true;
    size_t removed = 0;
    for (const auto &fi : matching) {
        if (QFile::remove(fi.absoluteFilePath())) ++removed;
        else {
            Warning() << logTag << " cleanup: could not remove " << fi.absoluteFilePath();
            ok = false;
        }
    }
    // If there are non-matching entries, don't try to rmdir (would fail anyway) and log them
    // so the operator can investigate.
    if (all.size() != matching.size()) {
        Warning() << logTag << " cleanup: " << absDirPath << " has "
                  << qlonglong(all.size() - matching.size())
                  << " entries outside the expected pattern(s) — leaving directory in place.";
        return false;
    }
    if (!QDir().rmdir(absDirPath)) {
        Warning() << logTag << " cleanup: could not rmdir " << absDirPath
                  << " (files removed: " << qlonglong(removed) << ")";
        ok = false;
    } else {
        Log() << logTag << " cleanup: removed " << absDirPath
              << " (" << qlonglong(removed) << " " << Util::Pluralize("file", removed) << ")";
    }
    return ok;
}

static void removeFileAbs(const QString &absPath, const QString &logTag)
{
    if (!QFile::exists(absPath)) return;
    if (QFile::remove(absPath))
        Log() << logTag << " cleanup: removed " << absPath;
    else
        Warning() << logTag << " cleanup: could not remove " << absPath;
}

void Controller::cleanupAfterPhaseBReady()
{
    static const QString kTag = QStringLiteral("[B-TxhashIndex]");
    if (options->keepPhaseBuildArtifacts) {
        Log() << kTag << " cleanup skipped (keep_phase_build_artifacts=true).";
        return;
    }

    // phase_b_runs/: populated with `run-shard-*-*.pbrun` files by runPhaseBRunGeneration.
    // phase_b_merged/: populated with `merged-shard-*.pbmrun` files by runPhaseBShardMerge.
    removeDirByPattern(phaseBRunDirPath(), {kPhaseBRunFilePattern}, kTag);
    removeDirByPattern(phaseBMergedDirPath(), {QStringLiteral("merged-shard-*.pbmrun")}, kTag);
    removeFileAbs(options->datadir + QDir::separator() + kPhaseBRunManifestFileName, kTag);
    removeFileAbs(options->datadir + QDir::separator() + kPhaseBMergeManifestFileName, kTag);

    // phase_a_segments/: `.paseg` files. Safe to delete once Phase B has ingested
    // them and `phase_a_derived.bin` exists (see `writePhaseADerivedIfAbsent`).
    // Phase C reads from the derived artefact instead, so segment files are no
    // longer needed past this point. Deletion was previously deferred to
    // PHASE_C_READY; moving it here frees 30-50 GiB of disk on mainnet hours
    // earlier in the pipeline — meaningful for operators on tight disk. If the
    // derived artefact is missing (old-format datadir, prior write failure),
    // keep `.paseg` so Phase C's fallback scan path still works.
    const QString derivedPath = phaseADerivedPath();
    if (!QFile::exists(derivedPath)) {
        Warning() << kTag << " phase_a_segments preserved at PHASE_B_READY — "
                     "phase_a_derived.bin is missing and Phase C will fall back to segment scan.";
    } else {
        removeDirByPattern(phaseASegmentDirPath(),
                           {kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, kTag);
    }
}

void Controller::cleanupAfterPhaseCReady()
{
    static const QString kTag = QStringLiteral("[C-ValidateAndCommit]");

    if (!options->keepPhaseBuildArtifacts) {
        // phase_a_segments/: in the normal case these have already been cleaned
        // at PHASE_B_READY (see `cleanupAfterPhaseBReady`). Retain the removal
        // here as a safety net for the unusual case where PHASE_B_READY's
        // cleanup skipped (e.g., phase_a_derived.bin was absent at the time).
        removeDirByPattern(phaseASegmentDirPath(),
                           {kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, kTag);

        // phase_a_derived.bin: no longer needed past PHASE_C_READY — the RocksDB
        // CFs are authoritative from here on. Remove to free ~36 MiB on mainnet.
        removeFileAbs(phaseADerivedPath(), kTag);
        // phase_c_progress_manifest.json: resumability checkpoint, no longer
        // needed past PHASE_C_READY (the sidecar entry in meta CF was already
        // cleared atomically with the PHASE_C_READY flip in
        // commitFastSyncReady). Remove the on-disk manifest too so the next
        // run starts clean.
        removeFileAbs(phaseCProgressManifestPath(), kTag);
    } else {
        Log() << kTag << " cleanup: phase_a_segments + phase_a_derived.bin preserved "
                 "(keep_phase_build_artifacts=true).";
    }

    if (!options->keepFastsyncSnapshot) {
        // Only meaningful if auto-dump was used (or the operator wrote into the same path).
        // If fastsync_snapshot_path points elsewhere, leave the operator's file alone.
        if (!options->fastsyncDumpDir.isEmpty()) {
            removeFileAbs(options->fastsyncDumpDir + QDir::separator() + QStringLiteral("utxo.dat"), kTag);
            // Partial is normally gone by now (renamed to utxo.dat on dump success), but be
            // defensive in case a failed cleanup in an earlier attempt left one behind.
            removeFileAbs(options->fastsyncDumpDir + QDir::separator() + QStringLiteral("utxo.dat.partial"), kTag);
        }
    } else {
        Log() << kTag << " cleanup: fast-sync snapshot preserved "
                 "(keep_fastsync_snapshot=true).";
    }
}

QString Controller::phaseAManifestPath() const
{
    return options->datadir + QDir::separator() + kPhaseManifestFileName;
}

QString Controller::phaseADerivedPath() const
{
    return options->datadir + QDir::separator() + kPhaseADerivedFileName;
}

QString Controller::phaseCProgressManifestPath() const
{
    return options->datadir + QDir::separator() + kPhaseCProgressManifestFileName;
}

bool Controller::tryLoadFastSyncResumeContext()
{
    static const QString kTag = QStringLiteral("[C-resume]");
    fastSyncResumeContext.reset();

    if (!storage)
        return false;
    if (options->fastsyncForceCrashWipe) {
        Log() << kTag << " fastsync_force_crash_wipe=true — skipping resume detection, "
                         "falling through to crash-wipe.";
        return false;
    }

    Storage::FastSyncSidecar sidecar;
    QString sidecarErr;
    const auto state = storage->inspectFastSyncBootState(&sidecar, &sidecarErr);
    if (state == Storage::FastSyncBootState::Unknown) {
        // Downgrade-safety refuse-to-start. Surface the upstream error verbatim
        // — it's already operator-actionable.
        throw InternalError(QStringLiteral("[C-resume] datadir requires a different Fulcrum "
                                           "version: %1").arg(sidecarErr));
    }
    if (state != Storage::FastSyncBootState::Resumable)
        return false;

    // From here on every failure is non-fatal — we just bail out of resume and
    // let the existing crash-wipe path take over. Log enough to make the
    // decision visible in logs.
    Log() << kTag << " sidecar mode=resumable, run_id=" << sidecar.runId
          << " — validating on-disk state for resume.";

    PhaseCProgressManifest::Data manifest;
    QString readErr;
    if (!PhaseCProgressManifest::read(phaseCProgressManifestPath(), &manifest, &readErr)) {
        Warning() << kTag << " progress manifest unreadable (" << readErr
                  << ") — falling through to crash-wipe.";
        return false;
    }
    if (manifest.fastSyncRunId != sidecar.runId) {
        Warning() << kTag << " manifest run_id=" << manifest.fastSyncRunId
                  << " does not match sidecar run_id=" << sidecar.runId
                  << " — falling through to crash-wipe.";
        return false;
    }
    if (manifest.rocksdbOptsVersion != 1u) {
        Warning() << kTag << " manifest rocksdb_opts_version=" << manifest.rocksdbOptsVersion
                  << " (this binary supports 1) — falling through to crash-wipe.";
        return false;
    }

    // phase_a_derived.bin must exist and be valid. We don't need to load the
    // whole thing here — just verify the file passes its CRC + structure
    // checks. That's a few seconds on mainnet.
    {
        PhaseADerived::DerivedData dummy;
        QString derivedErr;
        if (!PhaseADerived::read(phaseADerivedPath(), &dummy, &derivedErr)) {
            Warning() << kTag << " phase_a_derived.bin unreadable (" << derivedErr
                      << ") — falling through to crash-wipe.";
            return false;
        }
        if (dummy.endHeight < manifest.lastCompletedHeight) {
            Warning() << kTag << " derived end_height=" << dummy.endHeight
                      << " < manifest last_completed_height=" << manifest.lastCompletedHeight
                      << " (impossible — falling through to crash-wipe).";
            return false;
        }
    }

    // utxo.dat must still be present. If keep_fastsync_snapshot was off and
    // the prior run somehow cleaned it, resume is impossible — re-acquiring
    // the snapshot would mean the lastCompletedHeight prefix-sum is no longer
    // aligned with the new snapshot's base height.
    QString existingSnapshotPath;
    if (!options->fastsyncSnapshotPath.isEmpty()) {
        existingSnapshotPath = options->fastsyncSnapshotPath;
    } else if (!options->fastsyncDumpDir.isEmpty()) {
        existingSnapshotPath = options->fastsyncDumpDir + QDir::separator()
                              + QStringLiteral("utxo.dat");
    } else {
        Warning() << kTag << " neither fastsync_snapshot_path nor fastsync_dump_dir is set — "
                             "no path to look for the prior run's utxo.dat. Falling through.";
        return false;
    }
    if (!QFile::exists(existingSnapshotPath)) {
        Warning() << kTag << " expected snapshot at " << existingSnapshotPath
                  << " is missing — falling through to crash-wipe.";
        return false;
    }

    // All synchronous validations passed. The async pre-flight check (snapshot
    // base hash still canonical at endHeight, per-height hashes still match)
    // happens later in `[C-HistoryIndexBuild]`'s startup; if it fires reorg
    // recovery or detects a deep reorg, the existing fallback paths apply.
    FastSyncResumeContext ctx;
    ctx.runId = sidecar.runId;
    ctx.snapshotBaseHeight = manifest.snapshotBaseHeight;
    ctx.snapshotBaseHashHex = manifest.snapshotBaseHashHex;
    ctx.lastCompletedHeight = manifest.lastCompletedHeight;
    ctx.lastCompletedBlockHashHex = manifest.lastCompletedBlockHashHex;
    ctx.cumulativeTxsWritten = manifest.cumulativeTxsWritten;
    ctx.lastTxNumAssigned = manifest.lastTxNumAssigned;
    ctx.existingSnapshotPath = existingSnapshotPath;

    Log() << kTag << " RESUME viable: run_id=" << ctx.runId
          << ", snapshot_base_height=" << ctx.snapshotBaseHeight
          << ", last_completed_height=" << ctx.lastCompletedHeight
          << ", will resume from h=" << (ctx.lastCompletedHeight + 1u)
          << " using existing snapshot " << ctx.existingSnapshotPath;
    fastSyncResumeContext = std::move(ctx);
    return true;
}

void Controller::writePhaseADerivedIfAbsent(unsigned endHeight)
{
    static const QString kTag = QStringLiteral("[A-BlockCapture]");
    const QString dstPath = phaseADerivedPath();
    if (QFile::exists(dstPath)) {
        // Idempotent re-call from a subsequent PHASE_A_READY manifest write —
        // the derived artefact is already present from a previous transition
        // in this run. Nothing to do.
        return;
    }

    const QString segmentDir = phaseASegmentDirPath();
    PhaseASegmentReader::PrefixSumResult psum;
    QString err;
    const Tic tBuild;
    if (!PhaseASegmentReader::buildTxNum0PrefixSum(segmentDir, &psum, &err)) {
        // Non-fatal: `[C-HistoryIndexBuild]` will fall back to scanning `.paseg`
        // directly. Log a warning so operators notice.
        Warning() << kTag << " could not build phase_a_derived.bin prefix sum: " << err
                  << " — `[C-HistoryIndexBuild]` will fall back to .paseg scan at startup.";
        return;
    }
    if (psum.hasGap) {
        Warning() << kTag << " phase_a_derived.bin skipped — .paseg scan reports gaps; "
                     "`[C-HistoryIndexBuild]` will see the same gap and handle it.";
        return;
    }
    if (psum.maxHeight != endHeight) {
        // Gap-fill scenario (snapshot advanced past Phase A end). Phase C will
        // stitch the gap from bitcoind at runtime; persist only what Phase A
        // actually captured. The derived file is authoritative for
        // `[0, psum.maxHeight]` and downstream code already knows how to
        // extend beyond via `supplementalNTx`.
        DebugM(kTag, " phase_a_derived.bin: Phase A end=", psum.maxHeight,
               " differs from requested endHeight=", endHeight,
               " — writing derived for Phase A's actual end; Controller/Phase C will gap-fill.");
    }

    PhaseADerived::DerivedData data;
    data.endHeight = psum.maxHeight;
    data.totalTxCount = psum.totalTxCount;
    data.txNum0ByHeight = std::move(psum.txNum0ByHeight);
    data.blockHashByHeight = std::move(psum.blockHashByHeight);

    if (!PhaseADerived::write(dstPath, data, &err)) {
        Warning() << kTag << " failed to write phase_a_derived.bin: " << err
                  << " — `.paseg` segments remain the fallback.";
        return;
    }
    Log() << kTag << " wrote phase_a_derived.bin (end_height=" << data.endHeight
          << ", total_txs=" << data.totalTxCount
          << ", " << tBuild.msecStr() << " ms).";
}

QString Controller::phaseBManifestPath() const
{
    return options->datadir + QDir::separator() + kPhaseBManifestFileName;
}

QString Controller::phaseCManifestPath() const
{
    return options->datadir + QDir::separator() + kPhaseCManifestFileName;
}

QVariantMap Controller::phaseAManifestSnapshot() const
{
    std::lock_guard g(phaseAManifestMut);
    return phaseAManifestCache;
}

std::optional<unsigned> Controller::phaseAManifestCheckpointHeight() const
{
    const auto manifest = phaseAManifestSnapshot();
    const auto val = manifest.value("phase_a_checkpoint_height");
    bool ok = false;
    const auto cp = val.toULongLong(&ok);
    if (!ok)
        return std::nullopt;
    return unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max()));
}

std::optional<unsigned> Controller::phaseBManifestCheckpointHeight() const
{
    QFile file(phaseBManifestPath());
    if (!file.exists() || !file.open(QIODevice::ReadOnly))
        return std::nullopt;
    QJsonParseError err;
    const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
    if (err.error != QJsonParseError::NoError || !doc.isObject())
        return std::nullopt;
    const auto val = doc.object().toVariantMap().value("phase_b_checkpoint_height");
    bool ok = false;
    const auto cp = val.toULongLong(&ok);
    if (!ok)
        return std::nullopt;
    return unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max()));
}

std::optional<unsigned> Controller::phaseCManifestCheckpointHeight() const
{
    QFile file(phaseCManifestPath());
    if (!file.exists() || !file.open(QIODevice::ReadOnly))
        return std::nullopt;
    QJsonParseError err;
    const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
    if (err.error != QJsonParseError::NoError || !doc.isObject())
        return std::nullopt;
    const auto val = doc.object().toVariantMap().value("phase_c_checkpoint_height");
    bool ok = false;
    const auto cp = val.toULongLong(&ok);
    if (!ok)
        return std::nullopt;
    return unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max()));
}

QVariantMap Controller::phaseCManifestSnapshot() const
{
    return readJsonVariantMapFromPath(phaseCManifestPath());
}

void Controller::persistPhaseBManifest(const QString &state, const std::optional<unsigned> checkpointHeight,
                                       const bool phaseBReady, const std::optional<quint64> framesProcessed,
                                       const std::optional<quint64> txHashesSeen,
                                       const std::optional<quint64> runRecords,
                                       const std::optional<quint64> runFiles,
                                       const std::optional<quint64> mergedRecords,
                                       const std::optional<quint64> mergedFiles,
                                       const std::optional<quint64> ingestedRecords,
                                       const std::optional<quint64> ingestedFiles,
                                       const std::optional<quint64> phaseASegmentFiles,
                                       const std::optional<quint64> phaseASegmentBytes,
                                       const std::optional<qint64> phaseASegmentMaxMtimeUtc,
                                       const bool forceWrite)
{
    QVariantMap existing;
    {
        QFile file(phaseBManifestPath());
        if (file.exists() && file.open(QIODevice::ReadOnly)) {
            QJsonParseError err;
            const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
            if (err.error == QJsonParseError::NoError && doc.isObject())
                existing = doc.toVariant().toMap();
        }
    }

    QVariantMap toWrite = existing;
    toWrite["schema_version"] = kPhaseManifestSchemaVersion;
    toWrite["phase"] = "B";
    toWrite["state"] = state;
    toWrite["phase_b_ready"] = phaseBReady;
    if (checkpointHeight.has_value())
        toWrite["phase_b_checkpoint_height"] = qulonglong(*checkpointHeight);
    if (framesProcessed.has_value())
        toWrite["phase_b_frames_processed"] = qulonglong(*framesProcessed);
    if (txHashesSeen.has_value())
        toWrite["phase_b_txhashes_seen"] = qulonglong(*txHashesSeen);
    if (runRecords.has_value())
        toWrite["phase_b_run_records"] = qulonglong(*runRecords);
    if (runFiles.has_value())
        toWrite["phase_b_run_files"] = qulonglong(*runFiles);
    if (mergedRecords.has_value())
        toWrite["phase_b_merged_records"] = qulonglong(*mergedRecords);
    if (mergedFiles.has_value())
        toWrite["phase_b_merged_files"] = qulonglong(*mergedFiles);
    if (ingestedRecords.has_value())
        toWrite["phase_b_ingested_records"] = qulonglong(*ingestedRecords);
    if (ingestedFiles.has_value())
        toWrite["phase_b_ingested_files"] = qulonglong(*ingestedFiles);
    if (phaseASegmentFiles.has_value())
        toWrite["phase_a_segments_file_count"] = qulonglong(*phaseASegmentFiles);
    if (phaseASegmentBytes.has_value())
        toWrite["phase_a_segments_total_bytes"] = qulonglong(*phaseASegmentBytes);
    if (phaseASegmentMaxMtimeUtc.has_value())
        toWrite["phase_a_segments_max_mtime_utc"] = qlonglong(*phaseASegmentMaxMtimeUtc);
    if (storage) {
        const auto tip = storage->latestTip().first;
        if (tip >= 0)
            toWrite["storage_tip_height"] = qlonglong(tip);
    }
    toWrite["updated_at_utc"] = QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs);

    if (!forceWrite && existing == toWrite)
        return;

    QSaveFile sf(phaseBManifestPath());
    if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
        Warning() << "Unable to open Phase B manifest for writing: " << sf.fileName() << ": " << sf.errorString();
        return;
    }
    const auto json = QJsonDocument::fromVariant(toWrite).toJson(QJsonDocument::Indented);
    if (sf.write(json) != json.size() || !sf.commit()) {
        Warning() << "Unable to persist Phase B manifest: " << sf.fileName() << ": " << sf.errorString();
    }
}

void Controller::persistPhaseCManifest(const QString &state, const std::optional<unsigned> checkpointHeight,
                                       const bool phaseCReady, const bool forceWrite)
{
    QVariantMap existing = phaseCManifestSnapshot();

    QVariantMap toWrite = existing;
    toWrite["schema_version"] = kPhaseManifestSchemaVersion;
    toWrite["phase"] = "C";
    toWrite["state"] = state;
    toWrite["phase_c_ready"] = phaseCReady;
    if (checkpointHeight.has_value())
        toWrite["phase_c_checkpoint_height"] = qulonglong(*checkpointHeight);
    if (phaseCProgress.active || toWrite.contains("c_input_height"))
        toWrite["c_input_height"] = qulonglong(phaseCProgress.inputHeight);
    if (phaseCProgress.active || toWrite.contains("c_checkpoint_height"))
        toWrite["c_checkpoint_height"] = qulonglong(phaseCProgress.checkpointHeight);
    if (phaseCProgress.active || toWrite.contains("c_commit_seq"))
        toWrite["c_commit_seq"] = qulonglong(phaseCProgress.commitSeq);
    if (phaseCProgress.active || toWrite.contains("c_reorg_epoch"))
        toWrite["c_reorg_epoch"] = qulonglong(phaseCProgress.reorgEpoch);
    if (phaseCProgress.active || toWrite.contains("c_invariant_checks"))
        toWrite["c_invariant_checks"] = qulonglong(phaseCProgress.invariantChecks);
    if (phaseCProgress.active || toWrite.contains("c_invariant_failures"))
        toWrite["c_invariant_failures"] = qulonglong(phaseCProgress.invariantFailures);
    if (storage) {
        const auto tip = storage->latestTip().first;
        if (tip >= 0)
            toWrite["storage_tip_height"] = qlonglong(tip);
    }
    toWrite["updated_at_utc"] = QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs);

    if (!forceWrite && existing == toWrite)
        return;

    QSaveFile sf(phaseCManifestPath());
    if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
        Warning() << "Unable to open Phase C manifest for writing: " << sf.fileName() << ": " << sf.errorString();
        return;
    }
    const auto json = QJsonDocument::fromVariant(toWrite).toJson(QJsonDocument::Indented);
    if (sf.write(json) != json.size() || !sf.commit()) {
        Warning() << "Unable to persist Phase C manifest: " << sf.fileName() << ": " << sf.errorString();
    }
}

void Controller::updatePhaseCProgressForStrictReplay(const unsigned height, const bool forceCommit, const QStringView reason)
{
    if (!storage || options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return;
    if (!storage->isPhaseBReady() || storage->isPhaseCReady())
        return;

    if (!phaseCProgress.active) {
        const auto manifest = phaseCManifestSnapshot();
        bool okInput = false, okCp = false, okSeq = false, okEpoch = false, okChecks = false, okFailures = false;
        const auto input = manifest.value("c_input_height").toULongLong(&okInput);
        const auto cp = manifest.value("c_checkpoint_height").toULongLong(&okCp);
        const auto seq = manifest.value("c_commit_seq").toULongLong(&okSeq);
        const auto epoch = manifest.value("c_reorg_epoch").toULongLong(&okEpoch);
        const auto checks = manifest.value("c_invariant_checks").toULongLong(&okChecks);
        const auto failures = manifest.value("c_invariant_failures").toULongLong(&okFailures);
        phaseCProgress.active = true;
        phaseCProgress.inputHeight = okInput ? unsigned(std::min<qulonglong>(input, std::numeric_limits<unsigned>::max())) : height;
        phaseCProgress.checkpointHeight = okCp ? unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max())) : height;
        phaseCProgress.commitSeq = okSeq ? seq : 0u;
        phaseCProgress.reorgEpoch = okEpoch ? epoch : 0u;
        phaseCProgress.invariantChecks = okChecks ? checks : 0u;
        phaseCProgress.invariantFailures = okFailures ? failures : 0u;
        phaseCProgress.blocksSinceCheckpoint = phaseCProgress.checkpointHeight < height
                                                   ? unsigned(height - phaseCProgress.checkpointHeight) : 0u;
    }

    if (height > phaseCProgress.checkpointHeight)
        phaseCProgress.blocksSinceCheckpoint = height - phaseCProgress.checkpointHeight;

    const unsigned window = std::max(1u, options->phaseCCheckpointWindowBlocks);
    const bool shouldCommit = forceCommit || phaseCProgress.blocksSinceCheckpoint >= window;
    if (!shouldCommit)
        return;

    if (height > phaseCProgress.checkpointHeight)
        ++phaseCProgress.commitSeq;
    phaseCProgress.checkpointHeight = std::max(phaseCProgress.checkpointHeight, height);
    phaseCProgress.blocksSinceCheckpoint = 0u;
    persistPhaseCManifest(kPhaseManifestStateCRunning, phaseCProgress.checkpointHeight, false, true);
    if (!reason.isEmpty()) {
        const auto blockDateDisplay = formatBlockDateSuffix(storage.get(), phaseCProgress.checkpointHeight);
        Log() << "[C] checkpoint commit: checkpoint=" << phaseCProgress.checkpointHeight
              << ", commit_seq=" << qulonglong(phaseCProgress.commitSeq)
              << ", reorg_epoch=" << qulonglong(phaseCProgress.reorgEpoch)
              << ", reason=" << reason.toString()
              << blockDateDisplay;
    }
}

void Controller::notePhaseCReorgEvent(const unsigned priorTip, const unsigned newTip)
{
    if (!storage || options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return;
    if (!storage->isPhaseBReady())
        return;
    if (newTip >= priorTip)
        return;

    const unsigned depth = priorTip - newTip;
    if (!phaseCProgress.active)
        updatePhaseCProgressForStrictReplay(priorTip, false, {});

    if (storage->isPhaseCReady()) {
        storage->setPhaseCReady(false);
        Log() << "[C] reorg guard: cleared PHASE_C_READY after reorg depth=" << depth;
    }

    ++phaseCProgress.reorgEpoch;
    const unsigned window = std::max(1u, options->phaseCReorgDeltaWindowBlocks);
    if (depth > window) {
        phaseCProgress.checkpointHeight = newTip;
        phaseCProgress.blocksSinceCheckpoint = 0u;
        ++phaseCProgress.commitSeq;
        Log() << "[C] bounded rewind: depth=" << depth
              << " exceeded phase_c_reorg_delta_window_blocks=" << window
              << ", rewinding checkpoint to " << newTip;
    } else if (phaseCProgress.checkpointHeight > newTip) {
        phaseCProgress.checkpointHeight = newTip;
        phaseCProgress.blocksSinceCheckpoint = 0u;
    }
    persistPhaseCManifest(kPhaseManifestStateCRunning, phaseCProgress.checkpointHeight, false, true);
}

void Controller::collectPhaseCInvariantSamples(const PreProcessedBlockPtr &ppb)
{
    if (!ppb || !phaseCProgress.active)
        return;
    constexpr size_t kMaxSamples = 64u;
    if (phaseCProgress.invariantSampleHashXs.size() >= kMaxSamples)
        return;

    for (const auto &[hashX, ag] : ppb->hashXAggregated) {
        if (ag.txNumsInvolvingHashX.size() > 32u)
            continue;
        if (std::find(phaseCProgress.invariantSampleHashXs.begin(),
                      phaseCProgress.invariantSampleHashXs.end(), hashX) != phaseCProgress.invariantSampleHashXs.end()) {
            continue;
        }
        phaseCProgress.invariantSampleHashXs.push_back(hashX);
        if (phaseCProgress.invariantSampleHashXs.size() >= kMaxSamples)
            break;
    }
}

bool Controller::validatePhaseCReadiness(const unsigned checkpointHeight, QString *failureReasonOut)
{
    auto fail = [failureReasonOut](const QString &msg) {
        if (failureReasonOut)
            *failureReasonOut = msg;
        return false;
    };
    if (!storage)
        return fail(QStringLiteral("storage unavailable"));
    if (options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return fail(QStringLiteral("progressive mode is required"));
    if (!storage->isPhaseBReady())
        return fail(QStringLiteral("PHASE_B_READY is not set"));

    const auto tip = storage->latestTip().first;
    if (tip < 0)
        return fail(QStringLiteral("storage tip is unavailable"));
    if (unsigned(tip) != checkpointHeight)
        return fail(QStringLiteral("checkpoint does not match storage tip"));

    const auto phaseACp = phaseAManifestCheckpointHeight();
    if (!phaseACp.has_value() || *phaseACp < checkpointHeight)
        return fail(QStringLiteral("phase_a checkpoint is behind target checkpoint"));

    const auto phaseBCp = phaseBManifestCheckpointHeight();
    if (!phaseBCp.has_value() || *phaseBCp < checkpointHeight)
        return fail(QStringLiteral("phase_b checkpoint is behind target checkpoint"));

    const auto txnum = qlonglong(storage->getTxNum());
    if (txnum > 0) {
        const auto hash = storage->hashForTxNum(TxNum(txnum - 1), false, nullptr, true);
        if (!hash.has_value())
            return fail(QStringLiteral("txnum->txhash parity probe failed at latest txnum"));
    }
    if (checkpointHeight > 0 && storage->utxoSetSize() == 0u)
        return fail(QStringLiteral("utxo set is unexpectedly empty at non-genesis checkpoint"));

    // Invariant checks over sampled HashX values captured during strict replay:
    // balance should equal the fold(sum) of listunspent amounts.
    constexpr size_t kInvariantSampleBudget = 16u;
    size_t invariantChecksThisPass = 0u;
    for (const auto &hashX : phaseCProgress.invariantSampleHashXs) {
        if (invariantChecksThisPass >= kInvariantSampleBudget)
            break;
        const auto unspent = storage->listUnspent(hashX, Storage::TokenFilterOption::IncludeTokens);
        if (unspent.empty())
            continue;
        bitcoin::Amount folded = bitcoin::Amount::zero();
        for (const auto &utxo : unspent)
            folded += utxo.value;
        const auto [confirmed, unconfirmed] = storage->getBalance(hashX, Storage::TokenFilterOption::IncludeTokens);
        ++phaseCProgress.invariantChecks;
        ++invariantChecksThisPass;
        if (folded != confirmed + unconfirmed) {
            ++phaseCProgress.invariantFailures;
            return fail(QStringLiteral("invariant failure: balance != fold(listunspent) for sampled hashX"));
        }
    }
    return true;
}

QString Controller::phaseBRunDirPath() const
{
    return options->datadir + QDir::separator() + kPhaseBRunDirName;
}

QString Controller::phaseBMergedDirPath() const
{
    return options->datadir + QDir::separator() + kPhaseBMergedDirName;
}

bool Controller::runPhaseBRunGeneration(std::optional<unsigned> *checkpointOut,
                                        quint64 *runRecordsOut, quint64 *runFilesOut)
{
    if (!storage || !storage->isPhaseAReady() || storage->isPhaseBReady())
        return false;

    QDir runDir(phaseBRunDirPath());
    if (!runDir.exists() && !QDir().mkpath(runDir.path())) {
        Warning() << "[B-RunGen] unable to create run dir: " << runDir.path();
        return false;
    }

    QDir segDir(phaseASegmentDirPath());
    if (!segDir.exists())
        return false;

    QStringList files = segDir.entryList({kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, QDir::Files, QDir::Name);
    files.removeDuplicates();
    if (files.isEmpty())
        return false;
    const bool tipFirst = options ? options->phaseBTipFirst : Options::defaultPhaseBTipFirst;
    if (tipFirst) {
        std::stable_sort(files.begin(), files.end(), [](const QString &a, const QString &b) {
            const auto ia = parsePhaseASegmentIndex(a);
            const auto ib = parsePhaseASegmentIndex(b);
            if (ia.has_value() && ib.has_value())
                return *ia > *ib; // newest sequential segment first
            if (ia.has_value() != ib.has_value())
                return ia.has_value(); // prioritize sequential segments over shard catch-all files
            return a > b; // fallback: reverse lexical for remaining files
        });
    }

    const size_t shardCount = std::max<size_t>(1u, options ? size_t(options->phaseBShards)
                                                            : size_t(Options::defaultPhaseBShards));
    const size_t flushThresholdRecords = std::max<size_t>(
        1u, options ? size_t(options->phaseBRunFlushRecords) : size_t(Options::defaultPhaseBRunFlushRecords));
    const std::optional<unsigned> targetCheckpoint = [&]() -> std::optional<unsigned> {
        if (checkpointOut && checkpointOut->has_value())
            return *checkpointOut;
        return phaseAManifestCheckpointHeight();
    }();

    const QString runManifestPath = options->datadir + QDir::separator() + kPhaseBRunManifestFileName;
    const QString mergeManifestPath = options->datadir + QDir::separator() + kPhaseBMergeManifestFileName;

    const auto clearPhaseBArtifactsForFreshRun = [&]() {
        const auto runs = runDir.entryInfoList({kPhaseBRunFilePattern}, QDir::Files, QDir::Name);
        for (const auto &fi : runs)
            QFile::remove(fi.absoluteFilePath());
        QDir mergedDir(phaseBMergedDirPath());
        if (mergedDir.exists()) {
            const auto merged = mergedDir.entryInfoList(QDir::Files | QDir::NoDotAndDotDot);
            for (const auto &fi : merged)
                QFile::remove(fi.absoluteFilePath());
        }
        QFile::remove(mergeManifestPath);
    };

    const auto readRunRecordCount = [](const QString &path) -> std::optional<quint64> {
        QFile f(path);
        if (!f.open(QIODevice::ReadOnly))
            return std::nullopt;
        QDataStream ds(&f);
        ds.setByteOrder(QDataStream::LittleEndian);
        quint32 magic = 0, version = 0;
        quint64 count = 0;
        ds >> magic >> version >> count;
        if (ds.status() != QDataStream::Ok || magic != kPhaseBRunFileMagic || version != kPhaseBRunFileVersion)
            return std::nullopt;
        return count;
    };

    std::vector<std::vector<PhaseBRunRecord>> shardBuffers(shardCount);
    std::vector<quint64> shardRunIndex(shardCount, 0u);
    quint64 bufferedRecords = 0;
    quint64 totalRunRecords = 0;
    quint64 totalRunFiles = 0;
    std::optional<unsigned> maxHeightSeen;
    bool generationFailed = false;
    QSet<QString> completedSourceFiles;
    bool runGenerationComplete = false;

    {
        QFile mf(runManifestPath);
        if (mf.exists() && mf.open(QIODevice::ReadOnly)) {
            QJsonParseError err;
            const auto doc = QJsonDocument::fromJson(mf.readAll(), &err);
            if (err.error == QJsonParseError::NoError && doc.isObject()) {
                const auto m = doc.object().toVariantMap();
                runGenerationComplete = m.value("run_generation_complete").toBool();
                const auto completed = m.value("completed_source_files").toList();
                for (const auto &v : completed)
                    completedSourceFiles.insert(v.toString());
                bool ok = false;
                const auto cp = m.value("phase_b_checkpoint_height").toULongLong(&ok);
                if (ok && cp <= std::numeric_limits<unsigned>::max())
                    maxHeightSeen = unsigned(cp);
            }
        }
    }

    const auto existingRunInfos = runDir.entryInfoList({kPhaseBRunFilePattern}, QDir::Files, QDir::Name);
    if (!QFile::exists(runManifestPath) && !existingRunInfos.isEmpty()) {
        Warning() << "[B-RunGen] run files exist but run manifest is missing; resetting run artifacts";
        clearPhaseBArtifactsForFreshRun();
        completedSourceFiles.clear();
        runGenerationComplete = false;
    }

    if (runGenerationComplete) {
        if (!existingRunInfos.isEmpty()) {
            for (const auto &fi : existingRunInfos) {
                if (const auto c = readRunRecordCount(fi.absoluteFilePath()); c.has_value())
                    totalRunRecords += *c;
                ++totalRunFiles;
            }
            if (checkpointOut && maxHeightSeen.has_value())
                *checkpointOut = *maxHeightSeen;
            if (runRecordsOut)
                *runRecordsOut = totalRunRecords;
            if (runFilesOut)
                *runFilesOut = totalRunFiles;
            Log() << "[B-RunGen] run manifest already complete, reusing existing runs "
                  << "(files=" << qulonglong(totalRunFiles)
                  << ", records=" << qulonglong(totalRunRecords)
                  << ", checkpoint=" << (maxHeightSeen.has_value() ? QString::number(*maxHeightSeen) : QStringLiteral("<none>"))
                  << ")";
            return true;
        }
        Warning() << "[B-RunGen] run manifest says complete but no run files exist; rebuilding.";
        runGenerationComplete = false;
        completedSourceFiles.clear();
    }

    for (const auto &fi : existingRunInfos) {
        if (const auto pair = parsePhaseBRunShardAndIndex(fi.fileName()); pair.has_value()) {
            const auto [sh, idx] = *pair;
            if (sh < shardRunIndex.size())
                shardRunIndex[sh] = std::max<quint64>(shardRunIndex[sh], quint64(idx + 1u));
        }
        if (const auto c = readRunRecordCount(fi.absoluteFilePath()); c.has_value())
            totalRunRecords += *c;
        ++totalRunFiles;
    }

    const auto persistRunManifest = [&](const bool forceWrite, const bool complete) -> bool {
        Q_UNUSED(forceWrite);
        QVariantList completed;
        {
            QStringList sorted = completedSourceFiles.values();
            sorted.sort();
            completed.reserve(sorted.size());
            for (const auto &f : sorted)
                completed.push_back(f);
        }
        QVariantMap m{
            { "schema_version", kPhaseManifestSchemaVersion },
            { "phase", "B" },
            { "state", complete ? "B_RUNS_READY" : "B_RUN_GENERATION" },
            { "run_generation_complete", complete },
            { "completed_source_files", completed },
            { "run_files", qulonglong(totalRunFiles) },
            { "run_records", qulonglong(totalRunRecords) },
            { "updated_at_utc", QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs) },
        };
        if (maxHeightSeen.has_value())
            m["phase_b_checkpoint_height"] = qulonglong(*maxHeightSeen);
        QSaveFile sf(runManifestPath);
        if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
            Warning() << "[B-RunGen] unable to write run manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        const auto json = QJsonDocument::fromVariant(m).toJson(QJsonDocument::Indented);
        if (sf.write(json) != json.size() || !sf.commit()) {
            Warning() << "[B-RunGen] failed to persist run manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        return true;
    };

    const auto flushShard = [&](const size_t shard) -> bool {
        auto &buf = shardBuffers[shard];
        if (buf.empty())
            return true;
        std::sort(buf.begin(), buf.end(), [](const PhaseBRunRecord &a, const PhaseBRunRecord &b) {
            return comparePhaseBRunRecord(a, b) < 0;
        });
        const QString fileName = QStringLiteral("run-shard-%1-%2.pbrun")
                                     .arg(qulonglong(shard), 3, 10, QLatin1Char('0'))
                                     .arg(shardRunIndex[shard]++, 6, 10, QLatin1Char('0'));
        QSaveFile sf(runDir.filePath(fileName));
        if (!sf.open(QIODevice::WriteOnly)) {
            Warning() << "[B-RunGen] unable to open run file: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        QDataStream ds(&sf);
        ds.setByteOrder(QDataStream::LittleEndian);
        ds << quint32(kPhaseBRunFileMagic);
        ds << quint32(kPhaseBRunFileVersion);
        ds << quint64(buf.size());
        for (const auto &rec : buf) {
            ds << quint32(rec.height);
            if (sf.write(rec.txhash.data(), qint64(rec.txhash.size())) != qint64(rec.txhash.size())) {
                Warning() << "[B-RunGen] short write for run file: " << sf.fileName();
                return false;
            }
        }
        if (!sf.commit()) {
            Warning() << "[B-RunGen] failed to commit run file: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        totalRunRecords += quint64(buf.size());
        ++totalRunFiles;
        bufferedRecords -= quint64(buf.size());
        buf.clear();
        return true;
    };

    const auto flushAll = [&]() -> bool {
        for (size_t shard = 0; shard < shardBuffers.size(); ++shard) {
            if (!flushShard(shard))
                return false;
        }
        return true;
    };

    Log() << "[B-RunGen] building sharded/sorted runs from " << qulonglong(files.size())
          << " capture files, shards=" << qulonglong(shardCount)
          << ", flush_threshold_records=" << qulonglong(flushThresholdRecords)
          << ", target_checkpoint=" << (targetCheckpoint.has_value() ? QString::number(*targetCheckpoint)
                                                                     : QStringLiteral("<unknown>"))
          << ", order=" << (tipFirst ? QStringLiteral("tip-first") : QStringLiteral("oldest-first"));

    std::vector<QByteArray> txHashesScratch;
    quint64 runGenFramesSeen = 0u;
    quint64 runGenTxHashesSeen = 0u;
    double lastRunGenProgressTs = Util::getTimeSecs();
    int lastRunGenPctBucket = -1;
    unsigned lastRunGenHeightLogged = 0u;
    for (int i = 0; i < files.size(); ++i) {
        if (shutdownRequested(&stopFlag)) {
            Log() << "[B-RunGen] cancelled";
            return false;
        }
        const auto fileName = files.at(i);
        if (completedSourceFiles.contains(fileName))
            continue;
        const auto path = segDir.filePath(fileName);
        Log() << "[B-RunGen] [" << (i + 1) << "/" << files.size()
              << "] scanning " << fileName;

        auto payloadCb = [&](const QByteArray &payload) {
            if (generationFailed)
                return;
            unsigned h = 0u;
            if (!parsePhaseAFrameTxHashes(payload, &h, &txHashesScratch))
                return;
            ++runGenFramesSeen;
            runGenTxHashesSeen += quint64(txHashesScratch.size());
            if (!maxHeightSeen.has_value() || h > *maxHeightSeen)
                maxHeightSeen = h;
            for (const auto &txh : txHashesScratch) {
                if (txh.size() != 32)
                    continue;
                const auto shard = size_t(crc32_ieee(txh.constData(), size_t(txh.size())) % shardCount);
                PhaseBRunRecord rec;
                rec.height = quint32(h);
                std::memcpy(rec.txhash.data(), txh.constData(), rec.txhash.size());
                shardBuffers[shard].push_back(std::move(rec));
                ++bufferedRecords;
            }
            if (bufferedRecords >= quint64(flushThresholdRecords)) {
                if (!flushAll())
                    generationFailed = true;
            }
            const double now = Util::getTimeSecs();
            if ((now - lastRunGenProgressTs) >= 2.0) {
                QString pctDetail;
                int pctBucket = -1;
                if (targetCheckpoint.has_value() && *targetCheckpoint > 0u) {
                    const unsigned clamped = std::min(h, *targetCheckpoint);
                    const double pct = (double(clamped) * 100.0) / double(*targetCheckpoint);
                    pctBucket = int(pct);
                    pctDetail = QStringLiteral(", checkpoint_progress=%1% (%2/%3)")
                                    .arg(QString::number(pct, 'f', 1))
                                    .arg(clamped)
                                    .arg(*targetCheckpoint);
                }
                if (h != lastRunGenHeightLogged || pctBucket != lastRunGenPctBucket) {
                    const auto blockDateDisplay = formatBlockDateSuffix(storage.get(), h);
                    Log() << "[B-RunGen] progress: max_height_seen=" << h
                          << pctDetail
                          << ", frames_seen=" << qulonglong(runGenFramesSeen)
                          << ", tx_hashes_seen=" << qulonglong(runGenTxHashesSeen)
                          << ", buffered_records=" << qulonglong(bufferedRecords)
                          << ", completed_source_files=" << qulonglong(completedSourceFiles.size())
                          << "/" << qulonglong(files.size())
                          << blockDateDisplay;
                    lastRunGenHeightLogged = h;
                    lastRunGenPctBucket = pctBucket;
                }
                lastRunGenProgressTs = now;
            }
        };

        const auto stats = recoverPhaseAFrameFile(path, nullptr, {}, [this] { return shutdownRequested(&stopFlag); }, {}, payloadCb);
        if (stats.aborted || shutdownRequested(&stopFlag)) {
            Log() << "[B-RunGen] cancelled while scanning " << fileName;
            return false;
        }
        if (generationFailed)
            return false;
        if (!stats.ok) {
            Warning() << "[B-RunGen] unable to recover " << fileName << ", aborting run build";
            return false;
        }
        completedSourceFiles.insert(fileName);
        if (!persistRunManifest(false, false))
            return false;
    }

    if (!flushAll())
        return false;
    if (!persistRunManifest(true, true))
        return false;

    if (checkpointOut && maxHeightSeen.has_value())
        *checkpointOut = *maxHeightSeen;
    if (runRecordsOut)
        *runRecordsOut = totalRunRecords;
    if (runFilesOut)
        *runFilesOut = totalRunFiles;

    Log() << "[B-RunGen] complete: run_files=" << qulonglong(totalRunFiles)
          << ", run_records=" << qulonglong(totalRunRecords)
          << ", checkpoint=" << (maxHeightSeen.has_value() ? QString::number(*maxHeightSeen) : QStringLiteral("<none>"))
          << (maxHeightSeen.has_value() ? formatBlockDateSuffix(storage.get(), *maxHeightSeen) : QString{});
    return true;
}

bool Controller::runPhaseBShardMerge(std::optional<unsigned> *checkpointOut,
                                     quint64 *mergedRecordsOut, quint64 *mergedFilesOut)
{
    if (!storage || !storage->isPhaseAReady() || storage->isPhaseBReady())
        return false;

    QDir runDir(phaseBRunDirPath());
    if (!runDir.exists())
        return false;
    const auto runFiles = runDir.entryInfoList({kPhaseBRunFilePattern}, QDir::Files, QDir::Name);
    if (runFiles.isEmpty())
        return false;

    QDir mergedDir(phaseBMergedDirPath());
    if (!mergedDir.exists() && !QDir().mkpath(mergedDir.path())) {
        Warning() << "[B-ShardMerge] unable to create merged dir: " << mergedDir.path();
        return false;
    }

    std::map<size_t, QStringList> runsByShard;
    for (const auto &fi : runFiles) {
        if (const auto shard = parsePhaseBRunShardIndex(fi.fileName()); shard.has_value())
            runsByShard[*shard].push_back(fi.absoluteFilePath());
    }
    if (runsByShard.empty())
        return false;

    const QString mergeManifestPath = options->datadir + QDir::separator() + kPhaseBMergeManifestFileName;
    std::unordered_set<size_t> completedShards;
    {
        QFile file(mergeManifestPath);
        if (file.exists() && file.open(QIODevice::ReadOnly)) {
            QJsonParseError err;
            const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
            if (err.error == QJsonParseError::NoError && doc.isObject()) {
                const auto m = doc.object().toVariantMap();
                const auto lst = m.value("completed_shards").toList();
                for (const auto &v : lst) {
                    bool ok = false;
                    const auto n = v.toULongLong(&ok);
                    if (ok && n <= std::numeric_limits<size_t>::max())
                        completedShards.insert(size_t(n));
                }
            }
        }
    }

    quint64 totalMergedRecords = 0u, totalMergedFiles = 0u;
    std::optional<unsigned> effectiveCheckpoint = checkpointOut && checkpointOut->has_value()
                                                      ? *checkpointOut
                                                      : phaseBManifestCheckpointHeight();

    const auto mergedFilePathForShard = [&](const size_t shard) {
        return mergedDir.filePath(QStringLiteral("merged-shard-%1.pbmrun")
                                      .arg(qulonglong(shard), 3, 10, QLatin1Char('0')));
    };

    const auto readMergedCount = [&](const QString &path) -> std::optional<quint64> {
        QFile f(path);
        if (!f.exists() || !f.open(QIODevice::ReadOnly))
            return std::nullopt;
        QDataStream ds(&f);
        ds.setByteOrder(QDataStream::LittleEndian);
        quint32 magic = 0, version = 0;
        quint64 n = 0;
        ds >> magic >> version >> n;
        if (ds.status() != QDataStream::Ok || magic != kPhaseBMergedFileMagic || version != kPhaseBMergedFileVersion)
            return std::nullopt;
        return n;
    };

    const auto persistMergeManifest = [&](const bool forceWrite) {
        QVariantList done;
        {
            std::vector<size_t> sorted(completedShards.begin(), completedShards.end());
            std::sort(sorted.begin(), sorted.end());
            done.reserve(int(sorted.size()));
            for (const auto s : sorted)
                done.push_back(qulonglong(s));
        }
        QVariantMap m{
            { "schema_version", kPhaseManifestSchemaVersion },
            { "phase", "B" },
            { "state", "B_MERGING_RUNS" },
            { "completed_shards", done },
            { "total_shards", qulonglong(runsByShard.size()) },
            { "merged_records", qulonglong(totalMergedRecords) },
            { "merged_files", qulonglong(totalMergedFiles) },
            { "updated_at_utc", QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs) },
        };
        if (effectiveCheckpoint.has_value())
            m["phase_b_checkpoint_height"] = qulonglong(*effectiveCheckpoint);
        QSaveFile sf(mergeManifestPath);
        if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
            Warning() << "[B-ShardMerge] unable to write merge manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        const auto json = QJsonDocument::fromVariant(m).toJson(QJsonDocument::Indented);
        if (sf.write(json) != json.size() || !sf.commit()) {
            Warning() << "[B-ShardMerge] failed to persist merge manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        Q_UNUSED(forceWrite);
        return true;
    };

    Log() << "[B-ShardMerge] merging " << qulonglong(runFiles.size())
          << " run files across " << qulonglong(runsByShard.size()) << " shards";

    const auto totalShards = runsByShard.size();
    size_t shardOrdinal = 0u;
    for (const auto &[shard, files] : runsByShard) {
        ++shardOrdinal;
        if (shutdownRequested(&stopFlag)) {
            Log() << "[B-ShardMerge] cancelled";
            return false;
        }
        const auto outPath = mergedFilePathForShard(shard);
        if (completedShards.contains(shard) && QFile::exists(outPath)) {
            if (const auto c = readMergedCount(outPath); c.has_value()) {
                totalMergedRecords += *c;
                ++totalMergedFiles;
                continue;
            }
            // stale manifest entry; rebuild this shard
            completedShards.erase(shard);
        }

        std::vector<std::unique_ptr<PhaseBRunReader>> readers;
        readers.reserve(files.size());
        for (const auto &path : files) {
            auto rr = std::make_unique<PhaseBRunReader>();
            if (!rr->open(path)) {
                Warning() << "[B-ShardMerge] unable to open run file: " << path;
                return false;
            }
            if (rr->hasCurrent())
                readers.push_back(std::move(rr));
        }

        QSaveFile sf(outPath);
        if (!sf.open(QIODevice::WriteOnly)) {
            Warning() << "[B-ShardMerge] unable to open merged output: " << outPath << ": " << sf.errorString();
            return false;
        }
        QDataStream ds(&sf);
        ds.setByteOrder(QDataStream::LittleEndian);
        ds << quint32(kPhaseBMergedFileMagic);
        ds << quint32(kPhaseBMergedFileVersion);
        const qint64 countPos = sf.pos();
        ds << quint64(0);

        quint64 shardCount = 0u;
        std::optional<PhaseBRunRecord> lastWritten;
        for (;;) {
            int best = -1;
            for (int i = 0; i < int(readers.size()); ++i) {
                if (!readers[size_t(i)]->hasCurrent())
                    continue;
                if (best < 0) {
                    best = i;
                    continue;
                }
                if (comparePhaseBRunRecord(readers[size_t(i)]->current(), readers[size_t(best)]->current()) < 0)
                    best = i;
            }
            if (best < 0)
                break;
            const auto &rec = readers[size_t(best)]->current();
            const bool isDup = lastWritten.has_value() && comparePhaseBRunRecord(*lastWritten, rec) == 0;
            if (!isDup) {
                ds << quint32(rec.height);
                if (sf.write(rec.txhash.data(), qint64(rec.txhash.size())) != qint64(rec.txhash.size())) {
                    Warning() << "[B-ShardMerge] short write in merged output: " << outPath;
                    return false;
                }
                lastWritten = rec;
                ++shardCount;
            }
            if (!readers[size_t(best)]->advance()) {
                Warning() << "[B-ShardMerge] corrupt/short run input while reading shard " << qulonglong(shard);
                return false;
            }
        }

        if (!sf.seek(countPos)) {
            Warning() << "[B-ShardMerge] failed to seek count in merged output: " << outPath;
            return false;
        }
        QDataStream cds(&sf);
        cds.setByteOrder(QDataStream::LittleEndian);
        cds << quint64(shardCount);
        if (cds.status() != QDataStream::Ok) {
            Warning() << "[B-ShardMerge] failed to write count in merged output: " << outPath;
            return false;
        }
        if (!sf.commit()) {
            Warning() << "[B-ShardMerge] commit failed for merged output: " << outPath << ": " << sf.errorString();
            return false;
        }

        totalMergedRecords += shardCount;
        ++totalMergedFiles;
        completedShards.insert(shard);
        Log() << "[B-ShardMerge] completed shard " << qulonglong(shard)
              << " (" << qulonglong(shardOrdinal) << "/" << qulonglong(totalShards) << ")"
              << " from " << qulonglong(files.size()) << " runs, merged_records=" << qulonglong(shardCount);
        if (!persistMergeManifest(false))
            return false;
    }

    if (!persistMergeManifest(true))
        return false;

    if (checkpointOut)
        *checkpointOut = effectiveCheckpoint;
    if (mergedRecordsOut)
        *mergedRecordsOut = totalMergedRecords;
    if (mergedFilesOut)
        *mergedFilesOut = totalMergedFiles;

    Log() << "[B-ShardMerge] complete: merged_files=" << qulonglong(totalMergedFiles)
          << ", merged_records=" << qulonglong(totalMergedRecords)
          << ", checkpoint=" << (effectiveCheckpoint.has_value() ? QString::number(*effectiveCheckpoint)
                                                                 : QStringLiteral("<none>"))
          << (effectiveCheckpoint.has_value() ? formatBlockDateSuffix(storage.get(), *effectiveCheckpoint) : QString{});
    return true;
}

bool Controller::runPhaseBBulkIngest(std::optional<unsigned> *checkpointOut,
                                     quint64 *ingestedRecordsOut, quint64 *ingestedFilesOut)
{
    if (!storage || !storage->isPhaseAReady() || storage->isPhaseBReady())
        return false;

    QDir mergedDir(phaseBMergedDirPath());
    if (!mergedDir.exists())
        return false;
    const auto mergedFiles = mergedDir.entryInfoList({kPhaseBMergedFilePattern}, QDir::Files, QDir::Name);
    if (mergedFiles.isEmpty())
        return false;

    const QString ingestManifestPath = options->datadir + QDir::separator() + kPhaseBIngestManifestFileName;
    std::unordered_set<size_t> completedShards;
    {
        QFile file(ingestManifestPath);
        if (file.exists() && file.open(QIODevice::ReadOnly)) {
            QJsonParseError err;
            const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
            if (err.error == QJsonParseError::NoError && doc.isObject()) {
                const auto m = doc.object().toVariantMap();
                const auto lst = m.value("completed_shards").toList();
                for (const auto &v : lst) {
                    bool ok = false;
                    const auto n = v.toULongLong(&ok);
                    if (ok && n <= std::numeric_limits<size_t>::max())
                        completedShards.insert(size_t(n));
                }
            }
        }
    }

    quint64 totalIngestedRecords = 0u, totalIngestedFiles = 0u;
    std::optional<unsigned> effectiveCheckpoint = checkpointOut && checkpointOut->has_value()
                                                      ? *checkpointOut
                                                      : phaseBManifestCheckpointHeight();

    const auto readMergedCount = [](const QString &path) -> std::optional<quint64> {
        QFile f(path);
        if (!f.exists() || !f.open(QIODevice::ReadOnly))
            return std::nullopt;
        QDataStream ds(&f);
        ds.setByteOrder(QDataStream::LittleEndian);
        quint32 magic = 0, version = 0;
        quint64 n = 0;
        ds >> magic >> version >> n;
        if (ds.status() != QDataStream::Ok || magic != kPhaseBMergedFileMagic || version != kPhaseBMergedFileVersion)
            return std::nullopt;
        return n;
    };

    const auto persistIngestManifest = [&](const bool complete) {
        QVariantList done;
        {
            std::vector<size_t> sorted(completedShards.begin(), completedShards.end());
            std::sort(sorted.begin(), sorted.end());
            done.reserve(int(sorted.size()));
            for (const auto s : sorted)
                done.push_back(qulonglong(s));
        }
        QVariantMap m{
            { "schema_version", kPhaseManifestSchemaVersion },
            { "phase", "B" },
            { "state", complete ? "B_INGESTED" : "B_INGESTING_MERGED" },
            { "ingest_complete", complete },
            { "completed_shards", done },
            { "total_shards", qulonglong(mergedFiles.size()) },
            { "ingested_records", qulonglong(totalIngestedRecords) },
            { "ingested_files", qulonglong(totalIngestedFiles) },
            { "updated_at_utc", QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs) },
        };
        if (effectiveCheckpoint.has_value())
            m["phase_b_checkpoint_height"] = qulonglong(*effectiveCheckpoint);
        QSaveFile sf(ingestManifestPath);
        if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
            Warning() << "[B-BulkIngest] unable to write ingest manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        const auto json = QJsonDocument::fromVariant(m).toJson(QJsonDocument::Indented);
        if (sf.write(json) != json.size() || !sf.commit()) {
            Warning() << "[B-BulkIngest] failed to persist ingest manifest: " << sf.fileName() << ": " << sf.errorString();
            return false;
        }
        return true;
    };

    const size_t batchTargetRecords = std::max<size_t>(
        1u, options ? size_t(options->phaseBIngestBatchRecords) : size_t(Options::defaultPhaseBIngestBatchRecords));
    const unsigned compactionThrottle = options ? options->phaseBCompactionThrottle
                                                 : Options::defaultPhaseBCompactionThrottle;
    size_t effectiveBatchTarget = batchTargetRecords;
    quint64 throttleEvents = 0u;
    QString lastThrottleReason;
    unsigned lastThrottleSleepMsec = 0u;
    double lastThrottleLogTs = 0.0;
    std::vector<Storage::PhaseBTxHashHeightRecord> batch;
    batch.reserve(batchTargetRecords);

    const auto applyCompactionThrottle = [&]() {
        if (!compactionThrottle)
            return;
        const auto s = storage->phaseBCompactionStats();
        const quint64 pendingMiB = s.pendingCompactionBytes / (1024ull * 1024ull);
        const quint64 highPendingMiB = quint64(512u) * quint64(std::max(1u, compactionThrottle));
        const quint64 medPendingMiB = highPendingMiB / 2ull;
        unsigned sleepMsec = 0u;
        QString throttleReason;
        if (s.writeStopped) {
            sleepMsec = std::min(500u, 40u + compactionThrottle * 40u);
            effectiveBatchTarget = std::max<size_t>(1000u, effectiveBatchTarget / 2u);
            throttleReason = QStringLiteral("write_stopped");
        } else if (s.memtableFlushPending || s.level0Files >= quint64(8u + compactionThrottle)) {
            sleepMsec = std::min(300u, 15u + compactionThrottle * 20u);
            effectiveBatchTarget = std::max<size_t>(1000u, effectiveBatchTarget * 2u / 3u);
            throttleReason = s.memtableFlushPending ? QStringLiteral("memtable_flush_pending")
                                                    : QStringLiteral("level0_files_high");
        } else if (pendingMiB >= highPendingMiB) {
            sleepMsec = std::min(220u, 10u + compactionThrottle * 12u);
            effectiveBatchTarget = std::max<size_t>(1000u, effectiveBatchTarget * 3u / 4u);
            throttleReason = QStringLiteral("pending_compaction_high");
        } else if (pendingMiB >= medPendingMiB) {
            sleepMsec = std::min(120u, 5u + compactionThrottle * 6u);
            throttleReason = QStringLiteral("pending_compaction_medium");
        } else if (effectiveBatchTarget < batchTargetRecords) {
            effectiveBatchTarget = std::min(batchTargetRecords, effectiveBatchTarget + std::max<size_t>(1000u, batchTargetRecords / 10u));
        }
        if (sleepMsec) {
            ++throttleEvents;
            const double now = Util::getTimeSecs();
            const bool shouldLog = throttleReason != lastThrottleReason
                                   || sleepMsec != lastThrottleSleepMsec
                                   || (now - lastThrottleLogTs) >= 5.0;
            if (shouldLog) {
                Log() << "[B-BulkIngest] compaction throttle triggered "
                      << "(reason=" << throttleReason
                      << ", sleep_ms=" << sleepMsec
                      << ", pending_mib=" << qulonglong(pendingMiB)
                      << ", pending_high_mib=" << qulonglong(highPendingMiB)
                      << ", pending_med_mib=" << qulonglong(medPendingMiB)
                      << ", level0_files=" << qulonglong(s.level0Files)
                      << ", memtable_flush_pending=" << s.memtableFlushPending
                      << ", write_stopped=" << s.writeStopped
                      << ", effective_batch_records=" << qulonglong(effectiveBatchTarget)
                      << ", configured_batch_records=" << qulonglong(batchTargetRecords)
                      << ")";
                lastThrottleReason = throttleReason;
                lastThrottleSleepMsec = sleepMsec;
                lastThrottleLogTs = now;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(sleepMsec));
        }
    };

    const auto flushBatch = [&]() -> bool {
        if (batch.empty())
            return true;
        quint64 wrote = 0u;
        QString err;
        if (!storage->ingestPhaseBTxHashHeightBatch(batch, &wrote, &err)) {
            Warning() << "[B-BulkIngest] failed writing batch of "
                      << qulonglong(batch.size()) << " rows: " << err;
            return false;
        }
        totalIngestedRecords += wrote;
        batch.clear();
        applyCompactionThrottle();
        return true;
    };

    Log() << "[B-BulkIngest] ingesting merged shard outputs into RocksDB "
          << "(files=" << qulonglong(mergedFiles.size())
          << ", batch_records=" << qulonglong(batchTargetRecords)
          << ", compaction_throttle=" << compactionThrottle << ")";

    const auto totalMergedShards = mergedFiles.size();
    for (int shardOrdinal = 0; shardOrdinal < mergedFiles.size(); ++shardOrdinal) {
        const auto &fi = mergedFiles.at(shardOrdinal);
        if (shutdownRequested(&stopFlag)) {
            Log() << "[B-BulkIngest] cancelled";
            return false;
        }
        const auto shardOpt = parsePhaseBMergedShardIndex(fi.fileName());
        if (!shardOpt.has_value())
            continue;
        const auto shard = *shardOpt;
        const auto path = fi.absoluteFilePath();

        if (completedShards.contains(shard)) {
            if (const auto c = readMergedCount(path); c.has_value()) {
                totalIngestedRecords += *c;
                ++totalIngestedFiles;
                continue;
            }
            // stale manifest entry: drop and rebuild shard
            completedShards.erase(shard);
        }

        PhaseBRunReader reader;
        if (!reader.open(path, kPhaseBMergedFileMagic, kPhaseBMergedFileVersion)) {
            Warning() << "[B-BulkIngest] unable to open merged shard file: " << path;
            return false;
        }

        quint64 shardRows = 0u;
        while (reader.hasCurrent()) {
            const auto &rec = reader.current();
            Storage::PhaseBTxHashHeightRecord row;
            row.height = rec.height;
            row.txHash = QByteArray(rec.txhash.data(), int(rec.txhash.size()));
            batch.push_back(std::move(row));
            ++shardRows;
            if (batch.size() >= effectiveBatchTarget && !flushBatch())
                return false;
            if (!reader.advance()) {
                Warning() << "[B-BulkIngest] corrupt/short merged input while reading shard "
                          << qulonglong(shard);
                return false;
            }
        }
        if (!flushBatch())
            return false;

        ++totalIngestedFiles;
        completedShards.insert(shard);
        Log() << "[B-BulkIngest] completed shard "
              << qulonglong(shard) << "/" << qulonglong(totalMergedShards)
              << ", records=" << qulonglong(shardRows);
        if (!persistIngestManifest(false))
            return false;
    }

    if (!persistIngestManifest(true))
        return false;

    if (checkpointOut)
        *checkpointOut = effectiveCheckpoint;
    if (ingestedRecordsOut)
        *ingestedRecordsOut = totalIngestedRecords;
    if (ingestedFilesOut)
        *ingestedFilesOut = totalIngestedFiles;

    Log() << "[B-BulkIngest] complete: ingested_files=" << qulonglong(totalIngestedFiles)
          << ", ingested_records=" << qulonglong(totalIngestedRecords)
          << ", throttle_events=" << qulonglong(throttleEvents)
          << ", checkpoint=" << (effectiveCheckpoint.has_value() ? QString::number(*effectiveCheckpoint)
                                                                 : QStringLiteral("<none>"))
          << (effectiveCheckpoint.has_value() ? formatBlockDateSuffix(storage.get(), *effectiveCheckpoint) : QString{});
    return true;
}

bool Controller::runPhaseBProgressivePipeline(const QString &trigger, const bool prepareResources)
{
    if (!storage || options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return false;
    if (!storage->isPhaseAReady() || storage->isPhaseBReady())
        return false;

    if (prepareResources) {
        // Ensure Phase A hot-path state is fully drained before heavy Phase B file/DB work starts.
        resetPhaseAFastCapture();
        if (!flushPhaseASegmentCaptureFile())
            Warning() << "[B-TxhashIndex] prep: Phase A segment flush failed before starting Phase B";
        phaseASegmentCapture.activeFile.reset();
        Log() << "[B-TxhashIndex] prep: drained Phase A workers/queues and flushed capture files.";
    }

    Log() << "[B-TxhashIndex] start trigger: " << trigger;

    quint64 phaseBFrames = 0, phaseBTxHashes = 0;
    std::optional<unsigned> phaseBCp;
    const auto currentSegFootprint = computePhaseASegmentFootprint(phaseASegmentDirPath());
    const auto priorPhaseBManifest = readJsonVariantMapFromPath(phaseBManifestPath());
    const auto priorSegFootprint = phaseASegmentFootprintFromVariantMap(priorPhaseBManifest);
    const auto phaseAManifest = phaseAManifestSnapshot();
    const bool trustedPhaseACheckpoint = phaseAManifest.value("phase_a_checkpoint_trusted").toBool();
    const auto trustedPhaseACp = trustedPhaseACheckpoint ? phaseAManifestCheckpointHeight() : std::nullopt;
    const auto priorCp = phaseBManifestCheckpointHeight();
    if (trustedPhaseACp.has_value()) {
        phaseBCp = *trustedPhaseACp;
        if (priorCp.has_value() && *priorCp > *phaseBCp)
            phaseBCp = *priorCp;
        Log() << "[B-Recovery] fast-path: trusted Phase A checkpoint="
              << *trustedPhaseACp
              << ", prior_phase_b_checkpoint="
              << (priorCp.has_value() ? QString::number(*priorCp) : QStringLiteral("<none>"))
              << ". Skipping full Phase B recovery scan.";
    } else if (priorCp.has_value() && currentSegFootprint.has_value() && priorSegFootprint.has_value()
               && *currentSegFootprint == *priorSegFootprint) {
        phaseBCp = *priorCp;
        Log() << "[B-Recovery] fast-path: segment footprint unchanged since last run ("
              << formatPhaseASegmentFootprint(*currentSegFootprint)
              << "), reusing prior_phase_b_checkpoint=" << *priorCp
              << " and skipping full recovery scan.";
    } else if (const auto recoveredBCp = recoverPhaseBCheckpointFromSegments(&phaseBFrames, &phaseBTxHashes);
               recoveredBCp.has_value()) {
        if (priorCp.has_value()) {
            if (currentSegFootprint.has_value() && priorSegFootprint.has_value()
                && *currentSegFootprint != *priorSegFootprint) {
                Log() << "[B-Recovery] required: segment footprint changed since last run"
                      << " (previous: " << formatPhaseASegmentFootprint(*priorSegFootprint)
                      << ", current: " << formatPhaseASegmentFootprint(*currentSegFootprint) << ")";
            } else if (!priorSegFootprint.has_value() || !currentSegFootprint.has_value()) {
                Log() << "[B-Recovery] required: missing comparable segment footprint metadata"
                      << " (prior_checkpoint=" << *priorCp << ")";
            }
        }
        phaseBCp = *recoveredBCp;
        if (!priorCp.has_value() || *priorCp != *recoveredBCp) {
            Log() << "[B-TxhashIndex] checkpoint reconciled from segment replay: "
                  << (priorCp.has_value() ? QString::number(*priorCp) : QStringLiteral("<none>"))
                  << " -> " << *recoveredBCp;
        }
    }
    quint64 runRecords = 0, runFiles = 0;
    const bool runGenOk = runPhaseBRunGeneration(&phaseBCp, &runRecords, &runFiles);
    if (runGenOk) {
        Log() << "[B-TxhashIndex] startup run generation status: run_files=" << qulonglong(runFiles)
              << ", run_records=" << qulonglong(runRecords)
              << ", checkpoint=" << (phaseBCp.has_value() ? QString::number(*phaseBCp) : QStringLiteral("<none>"))
              << (phaseBCp.has_value() ? formatBlockDateSuffix(storage.get(), *phaseBCp) : QString{});
    }
    quint64 mergedRecords = 0, mergedFiles = 0;
    bool mergeOk = false;
    if (options->phaseBMergeEnable) {
        mergeOk = runPhaseBShardMerge(&phaseBCp, &mergedRecords, &mergedFiles);
        if (mergeOk) {
            Log() << "[B-TxhashIndex] startup shard-merge status: merged_files=" << qulonglong(mergedFiles)
                  << ", merged_records=" << qulonglong(mergedRecords)
                  << ", checkpoint=" << (phaseBCp.has_value() ? QString::number(*phaseBCp) : QStringLiteral("<none>"))
                  << (phaseBCp.has_value() ? formatBlockDateSuffix(storage.get(), *phaseBCp) : QString{});
        }
    } else {
        Log() << "[B-TxhashIndex] startup shard-merge skipped (phase_b_merge_enable=0)";
    }
    quint64 ingestedRecords = 0, ingestedFiles = 0;
    const bool ingestOk = runPhaseBBulkIngest(&phaseBCp, &ingestedRecords, &ingestedFiles);
    if (ingestOk) {
        Log() << "[B-TxhashIndex] startup bulk-ingest status: ingested_files=" << qulonglong(ingestedFiles)
              << ", ingested_records=" << qulonglong(ingestedRecords)
              << ", checkpoint=" << (phaseBCp.has_value() ? QString::number(*phaseBCp) : QStringLiteral("<none>"))
              << (phaseBCp.has_value() ? formatBlockDateSuffix(storage.get(), *phaseBCp) : QString{});
    }

    const bool phaseBPartial = runGenOk || mergeOk || ingestOk;
    const bool phaseBReadyNow = ingestOk && phaseBCp.has_value();
    if (phaseBReadyNow && storage->isPhaseCReady()) {
        storage->setPhaseCReady(false);
        phaseCProgress = {};
        persistPhaseCManifest(kPhaseManifestStateCBootstrap, phaseBCp, false, true);
        Log() << "[C] reset: cleared PHASE_C_READY because Phase B rebuilt indexing inputs.";
    }
    const bool justSetPhaseBReady = phaseBReadyNow && !storage->isPhaseBReady();
    if (justSetPhaseBReady) {
        storage->setPhaseBReady(true);
        Log() << "[B-TxhashIndex] transition: " << kPhaseManifestStateBReady;
    } else if (phaseBPartial) {
        Log() << "[B-TxhashIndex] transition: " << kPhaseManifestStateBPartial;
    }

    const QString phaseBState = phaseBReadyNow ? kPhaseManifestStateBReady
                            : (phaseBPartial ? kPhaseManifestStateBPartial
                                             : (phaseBCp.has_value() ? kPhaseManifestStateBRunning
                                                                     : kPhaseManifestStateBBootstrap));
    const auto segFileCount = currentSegFootprint.has_value() ? std::make_optional(currentSegFootprint->fileCount) : std::nullopt;
    const auto segTotalBytes = currentSegFootprint.has_value() ? std::make_optional(currentSegFootprint->totalBytes) : std::nullopt;
    const auto segMaxMtimeUtc = currentSegFootprint.has_value() ? std::make_optional(currentSegFootprint->maxMtimeUtcSecs) : std::nullopt;
    persistPhaseBManifest(phaseBState, phaseBCp, phaseBReadyNow, phaseBFrames, phaseBTxHashes,
                          runRecords, runFiles, mergedRecords, mergedFiles,
                          ingestedRecords, ingestedFiles,
                          segFileCount, segTotalBytes, segMaxMtimeUtc, true);
    // Clean up Phase B build artifacts now that the manifest reflects PHASE_B_READY. Runs /
    // merged / their manifests are only consumed by bulk-ingest, which is done. Segments stay
    // (PhaseC-HistoryIndexBuild's pre-pass still needs them); they're cleaned after PHASE_C_READY.
    if (justSetPhaseBReady) {
        cleanupAfterPhaseBReady();
    }
    if (phaseBReadyNow) {
        // Progressive mode always dispatches Phase C through the snapshot fast-sync pipeline.
        // If fast-sync cannot start (preconditions unmet — wrong bitcoind version, snapshot dir
        // unwritable, etc.), runPhaseCFastPipeline itself emits an operator-facing error and the
        // pipeline in-flight error paths retain a strict-replay safety net
        // (runPhaseCProgressivePipeline) for mid-flight failures. No outer-level silent fallback.
        if (!runPhaseCFastPipeline(QStringLiteral("phase-b-ready"))) {
            Error() << "[C] snapshot fast-sync could not start. Re-check config (bitcoind v25+ "
                    << "with `dumptxoutset` RPC available, `fastsync_dump_dir` writable from both "
                    << "containers), or set `progressive_boot_mode = strict` for a fully "
                    << "dependency-free boot.";
        }
    }
    return true;
}

bool Controller::runPhaseCProgressivePipeline(const QString &trigger)
{
    if (!storage)
        return false;
    // Strict-replay safety net for mid-flight fast-sync failures. Invoked by the fast-sync
    // pipeline's own error paths (abortAndFallback / fallbackToProgressive lambdas) — NOT as
    // an outer-dispatch fallback anymore. Only active in Progressive mode; strict mode uses
    // traditional block-by-block indexing and never enters this path.
    if (options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return false;
    if (!storage->isPhaseBReady() || storage->isPhaseCReady())
        return false;
    // RESUME defense-in-depth guard. If we got here with `fastSyncResumeContext`
    // populated, an upstream code path bypassed the explicit fallback guards.
    // The DB has partial Phase C state with an empty utxoset; addBlock() will
    // immediately FATAL-abort with double-spend false-positives. Refuse to
    // run and exit 42 so the next boot's crash-wipe handles it cleanly.
    if (fastSyncResumeContext.has_value()) {
        Error() << "[C] runPhaseCProgressivePipeline called with active resume context — "
                   "refusing (would addBlock() against an empty utxoset, corrupting the DB). "
                   "Exiting with code 42 so next boot crash-wipes. This indicates an upstream "
                   "code path missed a fastSyncResumeContext check; please report.";
        QTimer::singleShot(0, qApp, []{ qApp->exit(42); });
        return false;
    }

    std::optional<unsigned> checkpoint;
    if (const auto tip = storage->latestTip().first; tip >= 0)
        checkpoint = unsigned(tip);
    else if (const auto priorC = phaseCManifestCheckpointHeight(); priorC.has_value())
        checkpoint = priorC;
    else
        checkpoint = phaseBManifestCheckpointHeight();

    const auto manifest = phaseCManifestSnapshot();
    bool okInput = false, okCp = false, okSeq = false, okEpoch = false, okChecks = false, okFailures = false;
    const auto input = manifest.value("c_input_height").toULongLong(&okInput);
    const auto cp = manifest.value("c_checkpoint_height").toULongLong(&okCp);
    const auto seq = manifest.value("c_commit_seq").toULongLong(&okSeq);
    const auto epoch = manifest.value("c_reorg_epoch").toULongLong(&okEpoch);
    const auto checks = manifest.value("c_invariant_checks").toULongLong(&okChecks);
    const auto failures = manifest.value("c_invariant_failures").toULongLong(&okFailures);
    phaseCProgress.active = true;
    phaseCProgress.inputHeight = okInput ? unsigned(std::min<qulonglong>(input, std::numeric_limits<unsigned>::max()))
                                         : checkpoint.value_or(0u);
    phaseCProgress.checkpointHeight = okCp ? unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max()))
                                           : checkpoint.value_or(0u);
    phaseCProgress.commitSeq = okSeq ? seq : 0u;
    phaseCProgress.reorgEpoch = okEpoch ? epoch : 0u;
    phaseCProgress.invariantChecks = okChecks ? checks : 0u;
    phaseCProgress.invariantFailures = okFailures ? failures : 0u;
    phaseCProgress.invariantSampleHashXs.clear();
    phaseCProgress.blocksSinceCheckpoint = 0u;

    Log() << "[C] start trigger: " << trigger;
    Log() << "[C-Strict] Phase B is ready, enabling deterministic strict catch-up for spend-state parity.";
    persistPhaseCManifest(kPhaseManifestStateCRunning,
                          checkpoint.has_value() ? checkpoint : std::make_optional(phaseCProgress.checkpointHeight),
                          false, true);
    return true;
}

bool Controller::runPhaseCFastPipeline(const QString &trigger)
{
    // Snapshot-based fast-sync entrypoint. See enhancements/01-snapshot-fast-sync-spec.md for the
    // full design. This function is intentionally a slim orchestrator; the heavy lifting lives in
    // Storage::bulkLoadUtxosFromSnapshot (UTXO bulk load) and helpers to be introduced for the
    // history-index build (PhaseC-HistoryIndexBuild). (An originally-planned parallel shist-drain
    // sub-step was eliminated: shist is written directly by HistoryIndexBuild's workers now.)
    //
    // Return value:
    //   true  — fast-sync pipeline successfully started or completed.
    //   false — fast-sync cannot proceed; caller should fall back to runPhaseCProgressivePipeline.
    //
    // Fast-sync is a best-effort acceleration. Any failure here must leave the DB in a state from
    // which the traditional replay can take over without user intervention.

    if (!storage)
        return false;
    if (options->progressiveBootMode != Options::ProgressiveBootMode::Progressive) {
        // Mode mismatch — caller should not have dispatched here.
        return false;
    }
    if (!storage->isPhaseBReady() || storage->isPhaseCReady())
        return false;

    // Defensive crash-recovery precondition check.
    //
    // The canonical crash-recovery path now lives in Controller::startup(): on boot, if the
    // FAST_SYNC_IN_PROGRESS marker is still set, we auto-wipe partial state and retry (once;
    // second crash is fatal). By the time we reach runPhaseCFastPipeline, that recovery has
    // already run, and neither of the below invariants should fire. We keep the checks as a
    // defense-in-depth guard — if they DO fire, it means a non-startup code path somehow left
    // canonical DRAs non-empty or the marker set, and we must abort this attempt before
    // PhaseC-HistoryIndexBuild's appendHeader path corrupts the state further.
    //
    // EXCEPTION: when `fastSyncResumeContext` is populated (resume path), BOTH preconditions
    // are expected to fire — we INTENTIONALLY want to proceed against a non-empty headers DRA
    // (that's the whole point of resume) and the FAST_SYNC_IN_PROGRESS marker is preserved
    // across the resume restart. Skip both guards on the resume branch.
    const bool isResume = fastSyncResumeContext.has_value();
    const auto abortWithGuidance = [](const QString &reason) {
        Error() << "[C-SnapshotAcquisition] " << reason
                << " The DB is in a half-synced state that the startup crash-recovery did not "
                << "clean up. Wipe the datadir manually and restart, or set "
                << "`progressive_boot_mode = strict` for a dependency-free resync. Exiting.";
        QTimer::singleShot(0, qApp, []{ qApp->quit(); });
    };
    if (!isResume) {
        if (storage->isFastSyncInProgress()) {
            abortWithGuidance(QStringLiteral("FAST_SYNC_IN_PROGRESS marker is set AFTER startup "
                                             "crash-recovery — this should not happen."));
            return true; // suppress fallback — we're exiting
        }
        if (const auto tipOpt = storage->latestHeight(); tipOpt.has_value()) {
            abortWithGuidance(QStringLiteral("headers DRA is non-empty (latestHeight=%1) — "
                                              "a prior sync started writing.")
                                  .arg(*tipOpt));
            return true; // suppress fallback — we're exiting
        }
    }

    Log() << "[C] snapshot fast-sync start trigger: " << trigger;

    // Claim the orchestration-active interlock. From this point until a terminal outcome
    // (onFastC3Finished, a fatal exit, or a sync fallback), the state machine's GetBlocks
    // dispatcher defers — no traditional addBlock() writes can pollute the canonical DRAs
    // while we're mid-orchestration. The builder-active check (`if (fastC3Builder)`) alone is
    // insufficient because the auto-dump RPC takes seconds-to-minutes to complete, during
    // which fastC3Builder is still null. See Controller.h's fastSyncPipelineActive comment.
    //
    // The crash-recovery preconditions above already verified headers DRA is empty; claiming
    // the flag here keeps it that way.
    fastSyncPipelineActive = true;

    // Resolve snapshot source. Three mutually-exclusive branches:
    //
    //   1. Operator-provided path (fastsync_snapshot_path set) — regular file produced via
    //      `bitcoin-cli dumptxoutset /path latest` or a FIFO that the operator has wired up with a
    //      concurrent bitcoind writer. Simplest case, no RPC orchestration needed.
    //
    //   2. Auto-dump (fastsync_auto_dump=true, the default) — Fulcrum itself picks a path under
    //      {datadir}/fastsync/ and drives the `dumptxoutset` RPC. On success we continue with the
    //      freshly-written file. On failure (cross-host filesystem mismatch, bitcoind too old, RPC
    //      transport drop) we fail LOUD with an actionable message and exit — no silent degradation.
    //
    //   3. Neither — nothing to do; fall back to traditional Phase C.
    //
    // See enhancements/01-snapshot-fast-sync-spec.md (§"Phase C snapshot fast-sync pipeline" +
    // the "Auto RPC trigger" open item) for the design rationale behind branch 2.
    // Resume path: a prior run wrote a phase_c_progress_manifest.json and the
    // pre-flight at boot (`tryLoadFastSyncResumeContext`) confirmed that the
    // existing utxo.dat is still on disk + the derived artefact + the manifest
    // are all consistent. Skip the snapshot acquisition step entirely and feed
    // the existing snapshot file straight into the pipeline with the resume
    // height pivot.
    if (isResume) {
        const auto &ctx = *fastSyncResumeContext;
        Log() << "[C] resume path: skipping dumptxoutset; reusing snapshot at "
              << ctx.existingSnapshotPath;
        // Stamp fastSyncState from the resume context so the rest of the
        // pipeline (Phase C builder, post-build hooks) sees the same fields
        // it would on a fresh run, plus the persisted run_id.
        fastSyncState = FastSyncState{};
        fastSyncState.trigger = trigger;
        fastSyncState.snapshotPath = ctx.existingSnapshotPath;
        fastSyncState.snapshotHeight = ctx.snapshotBaseHeight;
        // Convert the persisted hex hash back to the internal byte order the
        // rest of the pipeline expects (LE 32-byte). The hex form on disk is
        // big-endian display; the in-memory `snapshotBaseBlockHash` is LE.
        QByteArray be = QByteArray::fromHex(ctx.snapshotBaseHashHex);
        if (be.size() == 32) {
            QByteArray le(32, Qt::Uninitialized);
            for (int i = 0; i < 32; ++i)
                le[i] = be[31 - i];
            fastSyncState.snapshotBaseBlockHash = le;
        }
        fastSyncState.runId = ctx.runId;

        if (!runPhaseCFastPipelineWithPath(ctx.existingSnapshotPath, trigger)) {
            // Resume failed AFTER the synchronous resume validation already
            // succeeded (snapshot file present, manifest valid, derived OK).
            // Whatever broke is async/transient — typically a bitcoind
            // transport hiccup during the snapshot pre-check.
            //
            // CRITICAL: do NOT fall through to runPhaseCProgressivePipeline
            // (strict replay). On a fresh run that path is safe because the
            // utxoset CF is empty; on resume the partial Phase C state has
            // ~hundreds of thousands of headers / shist entries written but
            // an empty utxoset (UtxoBulkLoad never ran). Strict replay
            // applies blocks via addBlock() against an empty utxoset and
            // CORRUPTS the DB with double-spend false-positives within
            // milliseconds (observed in practice during e2e testing).
            //
            // Instead: exit with code 42, leaving FAST_SYNC_IN_PROGRESS set
            // so the next boot's crash-wipe fires cleanly. With docker
            // restart=on-failure / systemd this auto-recovers.
            Error() << "[C] resume path failed — refusing to fall through to "
                       "strict replay (would corrupt the partial Phase C state "
                       "on disk). Exiting with code 42 so the next boot crash-"
                       "wipes and starts fresh. If this persists, set "
                       "fastsync_force_crash_wipe=true in your conf to skip "
                       "the resume attempt explicitly.";
            fastSyncPipelineActive = false;
            QTimer::singleShot(0, qApp, []{ qApp->exit(42); });
            // Return true to signal "do not run progressive replay fallback":
            // we're exiting anyway, and a `false` here would cause the caller
            // to dispatch addBlock() in the next event-loop iteration before
            // the exit happens.
            return true;
        }
        return true;
    }

    if (!options->fastsyncSnapshotPath.isEmpty()) {
        if (!runPhaseCFastPipelineWithPath(options->fastsyncSnapshotPath, trigger)) {
            // Sync failure — release interlock so caller's fallback to traditional Phase C
            // is allowed to dispatch block downloads.
            fastSyncPipelineActive = false;
            return false;
        }
        return true;
    }
    if (options->fastsyncAutoDump) {
        if (!beginAutoDumpForFastPipeline(trigger)) {
            fastSyncPipelineActive = false;
            return false;
        }
        return true;
    }
    Log() << "[C] no fastsync_snapshot_path configured and fastsync_auto_dump is "
             "disabled; unable to proceed.";
    fastSyncPipelineActive = false;
    return false;
}

bool Controller::runPhaseCFastPipelineWithPath(const QString &snapshotPath, const QString &trigger)
{
    QFile snapshotFile(snapshotPath);
    if (!snapshotFile.exists()) {
        Warning() << "[C-SnapshotAcquisition] snapshot path does not exist: " << snapshotPath;
        return false;
    }
    if (!snapshotFile.open(QIODevice::ReadOnly)) {
        Warning() << "[C-SnapshotAcquisition] cannot open snapshot path: " << snapshotFile.errorString();
        return false;
    }

    CoreUtxoSetReader::Reader reader(&snapshotFile);
    CoreUtxoSetReader::Header hdr;
    QString err;
    if (!reader.readHeader(&hdr, &err)) {
        Warning() << "[C-SnapshotAcquisition] snapshot header invalid: " << err;
        return false;
    }

    // Identify the network this snapshot claims to be for, purely for operator visibility. The
    // reader validates magic + version but does not enforce a network match — that check belongs
    // to a higher layer once we know what network Fulcrum itself is running against.
    auto networkName = [&hdr]() -> QString {
        namespace NM = CoreUtxoSetReader::NetworkMagic;
        if (hdr.networkMagic == NM::Mainnet)  return QStringLiteral("mainnet");
        if (hdr.networkMagic == NM::Testnet3) return QStringLiteral("testnet3");
        if (hdr.networkMagic == NM::Testnet4) return QStringLiteral("testnet4");
        if (hdr.networkMagic == NM::Signet)   return QStringLiteral("signet");
        if (hdr.networkMagic == NM::Regtest)  return QStringLiteral("regtest");
        return QStringLiteral("unknown");
    }();

    Log() << "[C-SnapshotAcquisition] snapshot header OK"
          << " (network=" << networkName
          << ", version=" << hdr.version
          << ", utxos=" << hdr.coinsCount
          << ", baseBlockHash=" << hdr.baseBlockHash.toHex() << ")";

    snapshotFile.close();

    if (fastC3Builder) {
        Warning() << "[C-HistoryIndexBuild] a builder is already active; "
                  << "this should not happen. Falling back.";
        return false;
    }

    if (!bitcoindmgr) {
        Warning() << "[C-SnapshotAcquisition] no BitcoinDMgr available. Falling back.";
        return false;
    }

    // Stash per-run state so the async chain below can find snapshotPath etc. without
    // recomputing it.
    //
    // RESUME branch: `runPhaseCFastPipeline` already pre-populated
    // `fastSyncState` with the persisted run_id + snapshot identity. Reset
    // would clobber that, so we preserve the existing state on resume.
    const bool isResume = fastSyncResumeContext.has_value();
    if (!isResume) {
        fastSyncState = FastSyncState{};
        fastSyncState.trigger = trigger;
        fastSyncState.snapshotPath = snapshotPath;
        fastSyncState.snapshotBaseBlockHash = hdr.baseBlockHash;
        // Mint a stable per-run UUID. Used by `[C-HistoryIndexBuild]`'s
        // checkpoint writer to pair `phase_c_progress_manifest.json` with
        // the meta-CF sidecar so the resume path can detect "this manifest
        // is from a wiped run". Without braces, lower-case hex.
        fastSyncState.runId = QUuid::createUuid().toString(QUuid::WithoutBraces).toLower();
    }
    // Stamp the meta-CF sidecar in `clean` mode (no manifest yet). The first
    // successful checkpoint write upgrades it to `resumable`. A failure to
    // write the sidecar here is non-fatal — the legacy FAST_SYNC_IN_PROGRESS
    // boolean still triggers crash-wipe, which is the correct behavior when
    // resume metadata is unavailable. On resume we re-stamp the same run_id
    // (which it already had) — harmless.
    if (storage) {
        Storage::FastSyncSidecar sc;
        sc.mode = isResume ? Storage::FastSyncSidecarMode::Resumable
                            : Storage::FastSyncSidecarMode::Clean;
        sc.runId = fastSyncState.runId;
        sc.minFulcrumSchema = 1;
        QString scErr;
        if (!storage->writeFastSyncSidecar(sc, &scErr)) {
            Warning() << "[C-SnapshotAcquisition] could not write fast-sync sidecar (run_id="
                      << fastSyncState.runId << "): " << scErr
                      << " — proceeding without resumability for this run.";
        }
    }

    // Resolve snapshot height via getblockheader RPC, then launch the full pipeline.
    // The snapshot header carries the base block hash in internal byte order. Bitcoind's RPC
    // takes the hash as DISPLAY-order hex (reversed), so we reverse it here before sending.
    QByteArray baseHashDisplay(hdr.baseBlockHash.size(), Qt::Uninitialized);
    for (int i = 0; i < hdr.baseBlockHash.size(); ++i)
        baseHashDisplay[i] = hdr.baseBlockHash[hdr.baseBlockHash.size() - 1 - i];
    const QString baseHashHex = QString::fromLatin1(baseHashDisplay.toHex());

    Log() << "[C-SnapshotAcquisition] resolving snapshot base-block height via getblockheader "
          << baseHashHex << " ...";

    // Fallback helper — MUST release the orchestration interlock before handing off to
    // runPhaseCProgressivePipeline, otherwise the progressive pipeline's state machine stays
    // deferred and nothing catches up.
    auto fallbackToProgressive = [this, trigger](const QString &why) {
        Warning() << "[C-SnapshotAcquisition] " << why << ". Falling back.";
        fastSyncPipelineActive = false;
        // RESUME guard: when resume context is active, partial Phase C state
        // (~hundreds of thousands of headers/shist entries with no utxoset)
        // is on disk. runPhaseCProgressivePipeline calls addBlock() against
        // an empty utxoset and immediately FATAL-aborts with "Failed to
        // spend ..." within milliseconds, corrupting the DB.
        // Exit with code 42 instead so the next boot's crash-wipe path
        // fires cleanly. Operator can also set fastsync_force_crash_wipe=true
        // to bypass any future resume attempt explicitly.
        if (fastSyncResumeContext.has_value()) {
            Error() << "[C] resume path failed at SnapshotAcquisition — refusing "
                       "to fall through to strict replay (would corrupt the partial "
                       "Phase C state on disk). Exiting with code 42 so the next "
                       "boot crash-wipes and starts fresh. Set "
                       "fastsync_force_crash_wipe=true to bypass resume explicitly.";
            QTimer::singleShot(0, qApp, []{ qApp->exit(42); });
            return;
        }
        runPhaseCProgressivePipeline(trigger);
    };

    auto onHeaderResult = [this, trigger, baseHashHex, fallbackToProgressive](const RPC::Message &resp) {
        const QVariantMap m = resp.result().toMap();
        bool ok = false;
        const auto h = m.value(QStringLiteral("height")).toLongLong(&ok);
        if (!ok || h < 0 || quint64(h) > std::numeric_limits<quint32>::max()) {
            fallbackToProgressive(QStringLiteral("bitcoind returned unparseable height for %1").arg(baseHashHex));
            return;
        }
        const quint32 snapshotHeight = quint32(h);
        fastSyncState.snapshotHeight = snapshotHeight;
        Log() << "[C-SnapshotAcquisition] snapshot height resolved to " << snapshotHeight;

        // Stage 2 auto-dump race: Phase A finished at some height M before the dumptxoutset RPC
        // completed, and bitcoind may have advanced during the dump so snapshotHeight > M. If so,
        // the PhaseC-HistoryIndexBuild pre-pass won't find nTx for heights (M, snapshotHeight] in `.paseg`, and
        // it would refuse to start. Pre-fetch the missing nTx via getblockhash+getblock RPCs and
        // pass the map into the builder so the pre-pass can stitch over the gap.
        const auto phaseAEndOpt = phaseAManifestCheckpointHeight();
        const quint32 phaseAEnd = phaseAEndOpt.has_value() ? quint32(*phaseAEndOpt) : 0u;
        if (!phaseAEndOpt.has_value()) {
            Warning() << "[C-SnapshotAcquisition] Phase A manifest has no checkpoint height; "
                         "proceeding without gap-fill supplement (PhaseC-HistoryIndexBuild will fail if a gap exists).";
        }

        auto launchWithSupplement = [this, snapshotHeight, trigger, fallbackToProgressive]
                                    (std::map<uint32_t, uint32_t> supplement) {
            Log() << "[C-HistoryIndexBuild] launching builder for [0, " << snapshotHeight
                  << "] (supplement covers " << supplement.size() << " heights)";
            QString startErr;
            if (!launchFastC3Builder(snapshotHeight, trigger, std::move(supplement), &startErr)) {
                // launchFastC3Builder failed to construct the builder — the interlock is still
                // held, so the fallback helper releases it before handing off to progressive.
                fallbackToProgressive(startErr);
            }
            // On success, the interlock stays held until onFastC3Finished releases it.
        };

        if (phaseAEndOpt.has_value() && snapshotHeight > phaseAEnd) {
            const quint32 gapStart = phaseAEnd + 1u;
            const quint32 gapEnd = snapshotHeight;
            Log() << "[C-SnapshotAcquisition] pre-pass gap detected — Phase A covers [0, " << phaseAEnd
                  << "], snapshot at " << snapshotHeight << ". Fetching nTx for "
                  << (gapEnd - gapStart + 1u) << " block(s) (" << gapStart << ".." << gapEnd
                  << ") from bitcoind before launching PhaseC-HistoryIndexBuild.";
            fetchNTxGapFromBitcoind(gapStart, gapEnd, launchWithSupplement,
                [fallbackToProgressive](const QString &err) {
                    fallbackToProgressive(QStringLiteral("pre-pass gap-fill failed: %1").arg(err));
                });
        } else {
            // Happy path: Phase A covers the snapshot height; no supplement needed.
            launchWithSupplement({});
        }
    };
    auto onHeaderError = [baseHashHex, fallbackToProgressive](const RPC::Message &resp) {
        fallbackToProgressive(QStringLiteral("getblockheader %1 returned error: %2")
                                  .arg(baseHashHex).arg(resp.errorMessage()));
    };
    auto onHeaderFail = [baseHashHex, fallbackToProgressive](const RPC::Message::Id &, const QString &msg) {
        fallbackToProgressive(QStringLiteral("getblockheader %1 transport failure: %2")
                                  .arg(baseHashHex).arg(msg));
    };

    bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockheader"),
                               QVariantList{baseHashHex, true},
                               onHeaderResult, onHeaderError, onHeaderFail);

    // Async path: the getblockheader callback launches the builder, whose `finished` signal
    // calls onFastC3Finished. Caller must NOT fall back synchronously.
    return true;
}

bool Controller::beginAutoDumpForFastPipeline(const QString &trigger)
{
    // Contract for this path (see enhancements/01-snapshot-fast-sync-spec.md §"Phase C snapshot
    // fast-sync pipeline" + "Auto RPC trigger" open item): Fulcrum orchestrates `dumptxoutset`
    // itself so operators get "install Fulcrum, it works" behaviour without pre-staging a
    // snapshot file.
    //
    // Precondition: bitcoind must be able to write the chosen path on its OWN filesystem. In
    // co-located deployments (same host, or a shared docker volume) this is implicit. In cross-
    // host deployments where no shared filesystem exists, the RPC fails with "Couldn't open file"
    // and we surface that as a fatal, actionable error — never silently fall back. The operator
    // decides whether to fix the deployment (share a volume) or set fastsync_auto_dump=false and
    // pre-arrange a snapshot manually.
    //
    // Version gate: `dumptxoutset` with a `type` arg ("latest"/"rollback"/"<hash>") landed in
    // Bitcoin Core v25. PhaseC-HistoryIndexBuild's Option δ (`getblock verbosity=3`) already needs v25+, so this
    // path's floor matches the rest of Progressive mode and we don't introduce a new requirement.
    // If bitcoind is older, the RPC returns an "Unknown named parameter" or "No such mempool or
    // blockchain transaction" style error and we fail loud.

    if (!bitcoindmgr) {
        Warning() << "[C-SnapshotAcquisition] no BitcoinDMgr available; cannot proceed.";
        return false;
    }

    // Pick the destination. Default is {datadir}/fastsync — kept under Fulcrum's datadir so
    // operator cleanup is a single rm -rf. If fastsync_dump_dir is set (typical in cross-container
    // docker setups where bitcoind can't see Fulcrum's datadir), use that directory instead. We
    // use a `.partial` suffix during the write and rename on success, matching the atomic-write
    // pattern used by Phase A/B manifests.
    const QString fastsyncDir = options->fastsyncDumpDir.isEmpty()
                                    ? (options->datadir + QDir::separator() + QStringLiteral("fastsync"))
                                    : options->fastsyncDumpDir;
    const QString partialPath = fastsyncDir + QDir::separator() + QStringLiteral("utxo.dat.partial");
    const QString finalPath   = fastsyncDir + QDir::separator() + QStringLiteral("utxo.dat");

    if (QDir dir; !dir.mkpath(fastsyncDir)) {
        Warning() << "[C-SnapshotAcquisition] cannot create auto-dump directory: " << fastsyncDir;
        return false;
    }

    // Crash-recovery cleanup: a prior run may have left a .partial from an interrupted RPC. It's
    // unusable (bitcoind's dumptxoutset is all-or-nothing) and would collide with our write. We
    // also remove any stale utxo.dat — the crash-recovery precondition in runPhaseCFastPipeline
    // (checked before we got here) already forced a datadir wipe if the DB was mid-sync, so any
    // leftover utxo.dat here is from a prior SUCCESSFUL sync that we'd just be overwriting anyway.
    if (QFile::exists(partialPath) && !QFile::remove(partialPath)) {
        Warning() << "[C-SnapshotAcquisition] cannot remove stale auto-dump partial: " << partialPath;
        return false;
    }
    if (QFile::exists(finalPath) && !QFile::remove(finalPath)) {
        Warning() << "[C-SnapshotAcquisition] cannot remove stale auto-dump snapshot: " << finalPath;
        return false;
    }

    const QString absPartial = QFileInfo(partialPath).absoluteFilePath();
    const int timeoutMs = options->fastsyncDumpTimeoutSecs * 1000;
    const quint32 tipOffset = options->fastsyncTipOffset;

    Log() << "[C-SnapshotAcquisition] auto-dump — asking bitcoind to write UTXO snapshot to "
          << absPartial << " (timeout " << options->fastsyncDumpTimeoutSecs << "s). This typically "
             "takes 15–45 minutes on mainnet.";
    if (tipOffset > 0) {
        Log() << "[C-SnapshotAcquisition] fastsync_tip_offset=" << tipOffset
              << " — snapshot will be anchored " << tipOffset << " block(s) below current tip via "
                 "`dumptxoutset rollback`. Strict replay will catch up the tail after PHASE_C_READY. "
                 "This avoids reorg-race failures by anchoring in the deeply-confirmed zone.";
    }

    // Suppress stale-connection reconnect while the long silent RPC is in flight. The dumptxoutset
    // call holds one client in the BitcoinDMgr pool for its entire duration; pings + other RPCs
    // continue on the remaining clients. See BitcoinD::do_ping isStale() logic: reconnect is
    // skipped when inBlockDownload=true.
    emit downloadingBlocks(true);

    auto onDumpResult = [this, trigger, partialPath, finalPath, absPartial](const RPC::Message &resp) {
        emit downloadingBlocks(false);

        // dumptxoutset returns { coins_written, base_hash, base_height, path, txoutset_hash, nchaintx }
        // (field names vary slightly across Core versions). We validate the few fields we care about.
        const QVariantMap m = resp.result().toMap();
        const qulonglong coinsWritten = m.value(QStringLiteral("coins_written")).toULongLong();
        const QString baseHash = m.value(QStringLiteral("base_hash")).toString();
        const QString writtenPath = m.value(QStringLiteral("path")).toString();
        Log() << "[C-SnapshotAcquisition] auto-dump complete — coins_written=" << coinsWritten
              << " base_hash=" << baseHash << " path=" << writtenPath;

        // Post-dump sanity + continuation. Any failure branch here MUST release the orchestration
        // interlock before surfacing to the progressive fallback, or the state machine will stay
        // deferred forever and the fallback syncs nothing.
        auto abortAndFallback = [this, trigger](const QString &why) {
            Warning() << "[C-SnapshotAcquisition] " << why << ". Falling back to traditional Phase C.";
            fastSyncPipelineActive = false;
            runPhaseCProgressivePipeline(trigger);
        };

        if (!QFile::exists(partialPath)) {
            QFile::remove(partialPath);
            abortAndFallback(QStringLiteral("auto-dump RPC reported success but file %1 does not exist")
                                 .arg(partialPath));
            return;
        }

        // Atomic rename — POSIX rename(2) is atomic on the same filesystem, so a crash here leaves
        // either the .partial (cleaned on next boot) or the final file (usable). QFile::rename
        // wraps rename(2) on POSIX.
        if (QFile::exists(finalPath)) QFile::remove(finalPath);
        if (!QFile::rename(partialPath, finalPath)) {
            abortAndFallback(QStringLiteral("cannot rename %1 to %2").arg(partialPath).arg(finalPath));
            return;
        }

        // Continue the pipeline with the freshly-written snapshot. runPhaseCFastPipelineWithPath
        // inherits the orchestration interlock; its own terminal paths release it.
        if (!runPhaseCFastPipelineWithPath(finalPath, trigger)) {
            abortAndFallback(QStringLiteral("auto-dump produced a snapshot at %1 but the pipeline "
                                            "refused to continue").arg(finalPath));
        }
    };

    // NOTE on Fatal() control flow: Fatal's destructor schedules qApp->quit() via
    // QTimer::singleShot(0, ...). The callback returns normally here; Fulcrum exits on the next
    // event-loop tick. We do not need to unwind fastSyncState etc. because we haven't seeded it
    // yet on this path (that's done inside runPhaseCFastPipelineWithPath, which we never reach on
    // the failure branches).
    // Shared-pointer indirection so `onDumpError` can retry via `submitDumpTxOutSet` without a
    // compile-time circular-capture. We pre-create the shared state, both lambdas capture the
    // shared_ptr by value, and we assign the actual callable to `*submitDumpTxOutSetFn` once all
    // lambdas have been defined below.
    auto submitDumpTxOutSetFn = std::make_shared<std::function<void(std::optional<quint32>)>>();

    auto onDumpError = [this, absPartial, tipOffset, submitDumpTxOutSetFn](const RPC::Message &resp) {
        const QString errMsg = resp.errorMessage();
        // Soft fallback: if the operator configured a rollback target but bitcoind's active
        // chainstate can't accommodate it (e.g., chainstate tip below our target because
        // bitcoind is mid-IBD, pruned past the target, or has internal state from an earlier
        // invalidateblock not fully cleaned up), retry with "latest" rather than killing
        // Fulcrum. Log a prominent warning so the operator knows the snapshot isn't anchored
        // at the safer depth they asked for — but at least fast-sync proceeds.
        //
        // bitcoin-core error fingerprints for rollback-specific failures (v25+):
        //   - "Could not roll back to requested height"      (chainstate / validity mismatch)
        //   - "Target block height N after current tip M"    (explicit target above active tip)
        //   - "Unable to find target block"                  (target not in bitcoind's index)
        //   - "no valid snapshot block ... can be loaded"    (no-target form, no blessed height)
        const bool isRollbackSpecificFailure =
            tipOffset > 0 &&
            (errMsg.contains(QLatin1String("roll back"), Qt::CaseInsensitive)
             || errMsg.contains(QLatin1String("after current tip"))
             || errMsg.contains(QLatin1String("target block"), Qt::CaseInsensitive)
             || errMsg.contains(QLatin1String("snapshot block"), Qt::CaseInsensitive));

        if (isRollbackSpecificFailure && *submitDumpTxOutSetFn) {
            Warning() << "[C-SnapshotAcquisition] `dumptxoutset rollback` failed: \"" << errMsg
                      << "\". Falling back to `dumptxoutset latest` — snapshot will be anchored at "
                      << "current tip instead of the requested tip-offset depth. Fast-sync will "
                      << "proceed but with the old reorg-race risk at the tip. To fix the root cause: "
                      << "check that bitcoind's chainstate is fully synced (`getchainstates`), that "
                      << "no blocks are pruned in the offset range, and that no recent "
                      << "`invalidateblock` operation left bitcoind in a half-validated state. "
                      << "Then set fastsync_tip_offset back to its configured value and retry.";
            (*submitDumpTxOutSetFn)(std::nullopt);
            return;
        }

        emit downloadingBlocks(false);
        // Release the orchestration interlock before Fatal() schedules qApp->quit(). Fatal's
        // quit runs on the next event-loop tick, and we don't want any state-machine tick in
        // between blocked on a stale flag.
        fastSyncPipelineActive = false;
        const QString modeDesc = tipOffset > 0
            ? QStringLiteral("rollback (depth=%1)").arg(tipOffset)
            : QStringLiteral("latest");
        // The three most common failure modes and the exact fix-it the operator needs.
        Fatal() << "[C-SnapshotAcquisition] auto-dump FAILED. bitcoind refused `dumptxoutset " << absPartial
                << " " << modeDesc << "` with: \"" << errMsg << "\".\n"
                << "  This typically means one of:\n"
                << "    * bitcoind cannot see the path " << absPartial << " on its own filesystem.\n"
                << "      If bitcoind runs in a separate container/host from Fulcrum, share the\n"
                << "      volume that contains " << options->datadir << " with bitcoind, or set\n"
                << "      fastsync_auto_dump=false and pre-arrange a snapshot file manually via\n"
                << "      `bitcoin-cli dumptxoutset /path/to/shared/utxo.dat latest` and point\n"
                << "      fastsync_snapshot_path at it.\n"
                << "    * bitcoind is older than v25 - Progressive mode needs v25+ for dumptxoutset\n"
                << "      with `type` arg and for the [C-HistoryIndexBuild] `getblock verbosity=3` path.\n"
                << "      Upgrade bitcoind, or set `progressive_boot_mode = strict` for a fully\n"
                << "      dependency-free block-by-block resync.\n"
                << "  Refusing to silently fall back to traditional Phase C - that would hide this\n"
                << "  setup error under a 20-hour sync.";
    };

    auto onDumpFail = [this, absPartial](const RPC::Message::Id &, const QString &msg) {
        emit downloadingBlocks(false);
        // See onDumpError for why we release the interlock before Fatal().
        fastSyncPipelineActive = false;
        Fatal() << "[C-SnapshotAcquisition] auto-dump RPC transport failure while writing " << absPartial
                << ": " << msg << ". This means bitcoind disconnected or Fulcrum's "
                   "configured fastsync_dump_timeout_secs (" << options->fastsyncDumpTimeoutSecs
                << "s) elapsed before the dump finished.\n"
                << "  Check bitcoind's logs for a crash or shutdown. If bitcoind is healthy but\n"
                << "  the dump genuinely needs longer (very slow disk, huge UTXO set), raise\n"
                << "  fastsync_dump_timeout_secs. Refusing to silently fall back to traditional\n"
                << "  Phase C.";
    };

    // Populate the shared-state submit function. Both `onDumpError` (for soft-fallback retry
    // with "latest") and the getblockcount callback (below) invoke this via `*submitDumpTxOutSetFn`.
    // If rollbackHeight has a value we pass `type="rollback"` + named `rollback=<height>`;
    // otherwise we use `type="latest"` (the original behavior).
    *submitDumpTxOutSetFn = [this, absPartial, onDumpResult, onDumpError, onDumpFail, timeoutMs]
                            (std::optional<quint32> rollbackHeight) {
        QVariantList args;
        if (rollbackHeight.has_value()) {
            // Canonical 3-arg form per bitcoin-core's own functional test
            // (`test/functional/rpc_dumptxoutset.py`), which calls:
            //   node.dumptxoutset("txoutset_fork.dat", "rollback", {"rollback": target_height})
            // Equivalent RPC params: [path, "rollback", {"rollback": N}]. When this fails with
            // "Could not roll back to requested height", it's NOT an invocation issue — it's
            // bitcoind's `DisconnectTip` refusing due to missing/unreadable undo data (see
            // bitcoin-core PR #30808 for the RAII-based failure handling added around this).
            // Our soft-fallback path retries with "latest" on such failures.
            QVariantMap opts;
            opts.insert(QStringLiteral("rollback"), qulonglong(*rollbackHeight));
            args = QVariantList{absPartial, QStringLiteral("rollback"), opts};
        } else {
            args = QVariantList{absPartial, QStringLiteral("latest")};
        }
        bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("dumptxoutset"),
                                   args, onDumpResult, onDumpError, onDumpFail, timeoutMs);
    };

    if (tipOffset == 0) {
        // No tip offset requested — original fast path (anchor at current tip).
        (*submitDumpTxOutSetFn)(std::nullopt);
        return true;
    }

    // Offset path: query bitcoind's current tip height first, then compute the rollback target
    // and issue the rollback-mode dump. Two-RPC dance but the first RPC is cheap (<10ms).
    auto onHeightResult = [this, submitDumpTxOutSetFn, tipOffset](const RPC::Message &resp) {
        bool ok = false;
        const auto tipHeight = resp.result().toULongLong(&ok);
        if (!ok) {
            emit downloadingBlocks(false);
            fastSyncPipelineActive = false;
            Fatal() << "[C-SnapshotAcquisition] getblockcount returned unparseable result while "
                       "computing fastsync_tip_offset target. Refusing to proceed.";
            return;
        }
        if (tipHeight < tipOffset) {
            // Chain is shorter than the requested offset — fall back to "latest". Typical only
            // on fresh regtest or very early testnet4 runs; not a real concern on mainnet.
            Warning() << "[C-SnapshotAcquisition] chain tip=" << tipHeight
                      << " is below fastsync_tip_offset=" << tipOffset
                      << ". Falling back to `dumptxoutset latest` (no rollback).";
            (*submitDumpTxOutSetFn)(std::nullopt);
            return;
        }
        const quint32 target = quint32(tipHeight - tipOffset);
        Log() << "[C-SnapshotAcquisition] tip=" << tipHeight << ", target=" << target
              << " (rollback depth=" << tipOffset << " block(s)). Issuing "
              << "`dumptxoutset rollback " << target << "` — bitcoind's chainstate will be "
                 "temporarily rolled back during the dump; RPCs may be slow until it completes.";
        (*submitDumpTxOutSetFn)(target);
    };
    auto onHeightError = [this](const RPC::Message &resp) {
        emit downloadingBlocks(false);
        fastSyncPipelineActive = false;
        Fatal() << "[C-SnapshotAcquisition] getblockcount failed while computing fastsync_tip_offset "
                << "target: " << resp.errorMessage() << ". Refusing to proceed (the snapshot's "
                   "anchor height cannot be determined).";
    };
    auto onHeightFail = [this](const RPC::Message::Id &, const QString &msg) {
        emit downloadingBlocks(false);
        fastSyncPipelineActive = false;
        Fatal() << "[C-SnapshotAcquisition] getblockcount transport failure while computing "
                << "fastsync_tip_offset target: " << msg;
    };

    bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockcount"),
                               QVariantList{}, onHeightResult, onHeightError, onHeightFail);
    return true;
}

bool Controller::launchFastC3Builder(quint32 endHeight, const QString &trigger,
                                     std::map<uint32_t, uint32_t> supplementalNTx,
                                     QString *errorOut)
{
    if (fastC3Builder) {
        if (errorOut) *errorOut = QStringLiteral("FastHistoryIndexBuilder already active");
        return false;
    }

    const QString segmentDir = phaseASegmentDirPath();

    // In-flight depth: reuse the `fastsync_shist_workers` option. 0 = use the builder's
    // internal default (currently 4). The builder treats this as a parser-side parallelism
    // knob; the writer path remains sequential.
    const unsigned inFlightDepth = options->fastsyncShistWorkers;
    // Pass the snapshot base block hash (authoritative endHeight hash from
    // dumptxoutset) to the builder so its pre-flight reorg check verifies the
    // snapshot base, not Phase A's captured max. Matters with fastsync_tip_offset
    // where Phase A captures above endHeight and its tip churns independently of
    // the deeply-anchored snapshot base.
    //
    // fastSyncState.snapshotBaseBlockHash is in internal (little-endian) byte order;
    // the builder compares it against `blockHashByHeight` entries which are in the
    // big-endian display form produced by Phase A's `BTC::Hash2ByteArrayRev`. Reverse
    // here so formats match and `QByteArray::toHex()` yields the display hex bitcoin-
    // core's `getblockheader` accepts directly.
    QByteArray snapshotBaseHashBE;
    if (fastSyncState.snapshotBaseBlockHash.size() == 32) {
        snapshotBaseHashBE.resize(32);
        for (int i = 0; i < 32; ++i)
            snapshotBaseHashBE[i] = fastSyncState.snapshotBaseBlockHash[31 - i];
    }
    // Resume support: when `tryLoadFastSyncResumeContext` populated the resume
    // context at boot, advance `startHeight` past the heights already
    // committed in the prior run. The builder reads from this height onward
    // and ignores already-written data — RocksDB's append-only DRAs naturally
    // tolerate the existing entries since the resumed range starts above
    // them. If the context is absent (fresh run) this defaults to 0.
    const quint32 resumeStartHeight =
        fastSyncResumeContext.has_value() ? (fastSyncResumeContext->lastCompletedHeight + 1u) : 0u;
    if (fastSyncResumeContext.has_value()) {
        Log() << "[C-HistoryIndexBuild] resume: startHeight=" << resumeStartHeight
              << " (manifest last_completed_height=" << fastSyncResumeContext->lastCompletedHeight
              << ", endHeight=" << endHeight << ")";
    }
    fastC3Builder = std::make_unique<FastHistoryIndexBuilder>(
        bitcoindmgr.get(), storage.get(), segmentDir, resumeStartHeight, endHeight, inFlightDepth,
        std::move(supplementalNTx), snapshotBaseHashBE, this);

    // Configure the builder's checkpoint cadence so a hard crash mid-Phase-C
    // can resume from `phase_c_progress_manifest.json` rather than re-running
    // the entire main scan. Run ID is the existing fastSyncState run UUID
    // (minted at Phase C start by the Controller — see runPhaseCFastPipeline).
    // Empty runId means we're in a smoke / unit-test path that hasn't set one
    // up; checkpointing is implicitly disabled in that case (manifestPath
    // stays empty).
    if (!fastSyncState.runId.isEmpty()) {
        FastHistoryIndexBuilder::CheckpointSettings cps;
        cps.runId = fastSyncState.runId;
        cps.manifestPath = phaseCProgressManifestPath();
        cps.snapshotBaseHeight = endHeight;
        cps.snapshotBaseHashHex = snapshotBaseHashBE.toHex();
        cps.blockInterval = options->fastsyncCheckpointBlockInterval;
        cps.timeSecs = options->fastsyncCheckpointTimeSecs;
        fastC3Builder->setCheckpointSettings(std::move(cps));
    }

    connect(fastC3Builder.get(), &FastHistoryIndexBuilder::progress, this,
            [lastTs = Util::getTimeSecs(), lastTxs = quint64(0), lastHeight = quint32(0)]
            (uint32_t currentHeight, uint32_t totalBlocks, quint64 cumulativeTxs,
             quint32 blockTimeUnix) mutable {
        // Match the traditional-replay [C-Strict] / Phase A progress-ping format: height,
        // percent, blocks/sec, txs/sec, [Blk: date]. Deltas computed since last ping; rate
        // auto-scales to per-min / per-hour on slow disks.
        const double now = Util::getTimeSecs();
        const double elapsed = std::max(now - lastTs, 0.00001);
        const quint64 blocksDelta = currentHeight > lastHeight ? quint64(currentHeight - lastHeight)
                                                               : quint64(currentHeight + 1u);
        const quint64 txsDelta = cumulativeTxs > lastTxs ? (cumulativeTxs - lastTxs) : cumulativeTxs;
        const double rateBlocks = double(blocksDelta) / elapsed;
        const double rateTx     = double(txsDelta)    / elapsed;
        const double pct = totalBlocks > 0u
                               ? (double(currentHeight + 1u) * 100.0 / double(totalBlocks))
                               : 0.0;
        // Small local formatRate — scales /sec → /min → /hour with an auto-chosen precision.
        auto formatRate = [](double rate, const char *thing) -> QString {
            if (rate <= 0.0) return {};
            QString unit = QStringLiteral("sec");
            if (rate < 1.0) { rate *= 60.0; unit = QStringLiteral("min"); }
            if (rate < 1.0) { rate *= 60.0; unit = QStringLiteral("hour"); }
            const int prec = rate < 10.0 ? (rate < 1.0 ? 3 : 2) : 1;
            return QStringLiteral(", %1 %2/%3")
                        .arg(QString::number(rate, 'f', prec))
                        .arg(QLatin1String(thing))
                        .arg(unit);
        };
        // Block date: take the time straight from the signal (the builder pulled it out of the
        // header before the write batch went out, so it's valid even though headerForHeight()
        // can't see the row yet).
        QString blockDate;
        if (blockTimeUnix != 0u) {
            const auto ts = QDateTime::fromSecsSinceEpoch(qint64(blockTimeUnix), QTimeZone::UTC);
            if (ts.isValid())
                blockDate = QStringLiteral(" [Blk: %1]")
                                .arg(ts.toString(QStringLiteral("yyyy-MM-dd HH:mm:ss")));
        }
        Log() << "[C-HistoryIndexBuild] height " << currentHeight
              << ", " << QString::number(pct, 'f', 1) << "%"
              << formatRate(rateBlocks, "blocks")
              << formatRate(rateTx, "txs")
              << blockDate;
        lastTs = now;
        lastTxs = cumulativeTxs;
        lastHeight = currentHeight;
    });
    connect(fastC3Builder.get(), &FastHistoryIndexBuilder::finished, this,
            [this, trigger](bool ok, const QString &msg) {
        onFastC3Finished(ok, msg, trigger);
    });

    QString startErr;
    if (!fastC3Builder->start(&startErr)) {
        fastC3Builder.reset();
        if (errorOut) *errorOut = QStringLiteral("[C-HistoryIndexBuild] start failed: %1").arg(startErr);
        return false;
    }

    // Builder is running. Stamp the FAST_SYNC_IN_PROGRESS marker NOW — once we hit this line,
    // the next writer batch could land at any moment. If Fulcrum crashes before PhaseC-ValidateAndCommit commits,
    // the marker remains set and the next boot's precondition in runPhaseCFastPipeline forces
    // the operator to wipe before retrying. This is the only guardrail against silently
    // combining partial fast-sync writes with a subsequent fresh attempt.
    storage->setFastSyncInProgress(true);

    // Switch the hot CFs into write-heavy tuning for the fast-sync window. Paired with
    // `storage->disableFastSyncWriteMode()` called from every onFastC3Finished exit path
    // (success OR fallback) — the restore triggers a manual compaction to flush the L0
    // backlog before tip-catch-up or progressive replay starts hitting reads.
    if (QString wmErr; !storage->enableFastSyncWriteMode(&wmErr)) {
        // Non-fatal: fast-sync can proceed at default tunings; just log the degradation.
        Warning() << "[C] could not enable fast-sync write-heavy tuning: " << wmErr
                  << ". Proceeding at default CF options; performance may be lower.";
    }
    return true;
}

void Controller::fetchNTxGapFromBitcoind(quint32 startH, quint32 endH,
                                         std::function<void(std::map<uint32_t, uint32_t>)> onOk,
                                         std::function<void(const QString &)> onFail)
{
    // Chain of async RPCs: for each height h in [startH, endH], issue getblockhash(h) then
    // getblock(hash, 1) to read back `nTx`. Verbosity 1 returns the block summary (including
    // nTx) without the full tx list — cheap response shape. We run them in parallel (one
    // outstanding chain per height) since BitcoinDMgr's client pool will multiplex across
    // its RPC clients; for a typical Stage 2 gap of 0-20 heights this is trivially fast.
    //
    // Careful shared state: we hand completion callbacks `shared_ptr` captures to a small
    // state struct that counts down and holds the accumulating map. When the last result
    // arrives (either success or failure), we invoke the appropriate terminal callback
    // exactly once.
    if (startH > endH) {
        // Empty range — call onOk immediately with an empty map.
        onOk({});
        return;
    }
    if (!bitcoindmgr) {
        onFail(QStringLiteral("bitcoindmgr is null"));
        return;
    }

    struct State {
        std::map<uint32_t, uint32_t> nTxByHeight;
        quint32 pending; // heights not yet answered
        bool terminated = false; // set when we've fired onOk or onFail
        std::function<void(std::map<uint32_t, uint32_t>)> onOk;
        std::function<void(const QString &)> onFail;
    };
    auto st = std::make_shared<State>();
    st->pending = endH - startH + 1u;
    st->onOk = std::move(onOk);
    st->onFail = std::move(onFail);

    auto finishWithError = [st](const QString &err) {
        if (st->terminated) return;
        st->terminated = true;
        st->onFail(err);
    };
    auto maybeFinishOk = [st] {
        if (st->terminated) return;
        if (st->pending == 0u) {
            st->terminated = true;
            st->onOk(std::move(st->nTxByHeight));
        }
    };

    for (quint32 h = startH; h <= endH; ++h) {
        // Step 1: getblockhash(h).
        auto onHashOk = [this, h, st, finishWithError, maybeFinishOk](const RPC::Message &resp) {
            if (st->terminated) return;
            const QString hashHex = resp.result().toString();
            if (hashHex.isEmpty()) {
                finishWithError(QStringLiteral("getblockhash(%1) returned empty hash").arg(h));
                return;
            }
            // Step 2: getblock(hash, 1) — verbosity 1 gives us nTx without the tx list.
            auto onBlockOk = [h, st, finishWithError, maybeFinishOk](const RPC::Message &bresp) {
                if (st->terminated) return;
                const QVariantMap bm = bresp.result().toMap();
                bool nok = false;
                const auto nTxLL = bm.value(QStringLiteral("nTx")).toULongLong(&nok);
                if (!nok || nTxLL > std::numeric_limits<uint32_t>::max()) {
                    finishWithError(QStringLiteral("getblock verbosity=1 for height %1 returned "
                                                   "unparseable or out-of-range nTx").arg(h));
                    return;
                }
                st->nTxByHeight[h] = uint32_t(nTxLL);
                --st->pending;
                maybeFinishOk();
            };
            auto onBlockErr = [h, finishWithError](const RPC::Message &bresp) {
                finishWithError(QStringLiteral("getblock verbosity=1 for height %1 returned error: %2")
                                    .arg(h).arg(bresp.errorMessage()));
            };
            auto onBlockFail = [h, finishWithError](const RPC::Message::Id &, const QString &msg) {
                finishWithError(QStringLiteral("getblock verbosity=1 for height %1 transport failure: %2")
                                    .arg(h).arg(msg));
            };
            bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblock"),
                                       QVariantList{hashHex, qulonglong(1)},
                                       onBlockOk, onBlockErr, onBlockFail);
        };
        auto onHashErr = [h, finishWithError](const RPC::Message &resp) {
            finishWithError(QStringLiteral("getblockhash(%1) returned error: %2")
                                .arg(h).arg(resp.errorMessage()));
        };
        auto onHashFail = [h, finishWithError](const RPC::Message::Id &, const QString &msg) {
            finishWithError(QStringLiteral("getblockhash(%1) transport failure: %2").arg(h).arg(msg));
        };
        bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockhash"),
                                   QVariantList{qulonglong(h)}, onHashOk, onHashErr, onHashFail);
    }
}

bool Controller::runFastC2UtxoBulkLoad(QString *errorOut)
{
    if (fastSyncState.snapshotPath.isEmpty()) {
        if (errorOut) *errorOut = QStringLiteral("[C-UtxoBulkLoad] snapshot path empty (state lost?)");
        return false;
    }
    QFile f(fastSyncState.snapshotPath);
    if (!f.open(QIODevice::ReadOnly)) {
        if (errorOut) *errorOut = QStringLiteral("[C-UtxoBulkLoad] cannot re-open snapshot: %1").arg(f.errorString());
        return false;
    }
    CoreUtxoSetReader::Reader reader(&f);
    CoreUtxoSetReader::Header hdr;
    QString err;
    if (!reader.readHeader(&hdr, &err)) {
        if (errorOut) *errorOut = QStringLiteral("[C-UtxoBulkLoad] snapshot re-open header parse failed: %1").arg(err);
        return false;
    }

    // Resolver closure — PhaseC-HistoryIndexBuild has (by design) written every tx hash covered by the snapshot
    // height range into txhash2txnum, so every snapshot entry's txHash should resolve. Any miss
    // is fatal: either the snapshot contains a tx we didn't index (inconsistent state) or the
    // snapshot was produced from a chain state we don't have.
    auto resolver = [this](const QByteArray &txHash, QString *missingErr) -> std::optional<TxNum> {
        const auto optTxNum = storage->resolveTxNum(txHash);
        if (!optTxNum.has_value() && missingErr)
            *missingErr = QStringLiteral("txHash %1 not present in txhash2txnum after PhaseC-HistoryIndexBuild")
                              .arg(QString(txHash.toHex()));
        return optTxNum;
    };

    // Progress callback: match the spec 03 §5.5 format for UTXO-iterating phases —
    // `N / total coins, P%, R kUTXOs/sec, R MB/sec`. Rates are deltas since last ping so a
    // slow disk shows decreasing throughput clearly; formatRate auto-scales to /min /hour.
    auto progress = [lastTs = Util::getTimeSecs(), lastLoaded = quint64(0)]
                    (quint64 loaded, quint64 total) mutable {
        const double now = Util::getTimeSecs();
        const double elapsed = std::max(now - lastTs, 0.00001);
        const quint64 utxoDelta = loaded > lastLoaded ? (loaded - lastLoaded) : loaded;
        const double rateUtxos = double(utxoDelta) / elapsed;
        // Bytes rate: assumed 20-ish bytes per UTXO entry on average in the dumptxoutset
        // stream (txid32 + varint coin metadata + compressed script). Close enough for the
        // operator-facing ping; exact byte tracking would require threading file-pos through
        // bulkLoadUtxosFromSnapshot which isn't worth the invasive API change for a cosmetic
        // rate. Label it MB/sec all the same.
        constexpr double kBytesPerUtxo = 20.0;
        const double rateBytes = rateUtxos * kBytesPerUtxo;
        auto formatRate = [](double rate, const char *thing) -> QString {
            if (rate <= 0.0) return {};
            QString unit = QStringLiteral("sec");
            if (rate < 1.0) { rate *= 60.0; unit = QStringLiteral("min"); }
            if (rate < 1.0) { rate *= 60.0; unit = QStringLiteral("hour"); }
            const int prec = rate < 10.0 ? (rate < 1.0 ? 3 : 2) : 1;
            return QStringLiteral(", %1 %2/%3")
                        .arg(QString::number(rate, 'f', prec))
                        .arg(QLatin1String(thing))
                        .arg(unit);
        };
        // UTXOs in k (thousands) — mainnet snapshot is ~92M coins; raw numbers are unwieldy.
        const QString kUtxosRate = formatRate(rateUtxos / 1000.0, "kUTXOs");
        // Bytes in MB.
        const QString mbRate = formatRate(rateBytes / (1024.0 * 1024.0), "MB");
        if (total > 0u) {
            const double pct = (100.0 * double(loaded)) / double(total);
            Log() << "[C-UtxoBulkLoad] " << loaded << " / " << total << " coins, "
                  << QString::number(pct, 'f', 1) << "%" << kUtxosRate << mbRate;
        } else {
            Log() << "[C-UtxoBulkLoad] " << loaded << " coins loaded" << kUtxosRate << mbRate;
        }
        lastTs = now;
        lastLoaded = loaded;
    };

    const Tic t0;
    Log() << "[C-UtxoBulkLoad] starting: UTXO bulk-load (" << hdr.coinsCount
          << " utxos at snapshot height " << fastSyncState.snapshotHeight << ")";
    QString loadErr;
    if (!storage->bulkLoadUtxosFromSnapshot(reader, resolver, progress, &loadErr)) {
        if (errorOut) *errorOut = QStringLiteral("[C-UtxoBulkLoad] failed: %1").arg(loadErr);
        return false;
    }
    Log() << "[C-UtxoBulkLoad] bulk-load complete in " << t0.msecStr() << " msec";
    return true;
}

void Controller::onFastC3Finished(bool ok, const QString &message, const QString &trigger)
{
    // Builder is done. Clear the member so the scaffold can be restarted in a future fast-sync
    // attempt (e.g. operator reconfigures and restarts Fulcrum).
    fastC3Builder.reset();

    // Any fallback exit must release the orchestration interlock — otherwise the progressive
    // pipeline's state machine stays deferred forever.
    // Restore normal CF tunings and kick off a catch-up compaction on the hot CFs. Called
    // from every exit path below (success + fallback). Safe to call even if enable failed
    // earlier — it just restores defaults and compacts, both idempotent.
    auto restoreNormalWriteMode = [this] {
        if (QString wmErr; !storage->disableFastSyncWriteMode(&wmErr))
            Warning() << "[C] could not restore normal CF tuning: " << wmErr
                      << ". The auto-compactor will catch up eventually.";
    };

    auto fallbackToProgressive = [this, trigger, restoreNormalWriteMode](const QString &why) {
        Warning() << why << ". Falling back to traditional Phase C replay.";
        restoreNormalWriteMode();
        fastSyncPipelineActive = false;
        runPhaseCProgressivePipeline(trigger);
        AGAIN();
    };

    // Some PhaseC-HistoryIndexBuild failures indicate Phase B's `txhash2txnum` entries are potentially
    // stale — specifically, any reorg-caused failure (pre-flight, tip-catch-up recovery
    // exhausted, or mid-scan `applyFastSyncBlock` guard fire). In those cases Phase B
    // ingested tx hashes from `.paseg` frames that captured an orphan-chain view, and
    // traditional strict replay starts ABOVE the Phase B checkpoint — so those orphan
    // hashes would linger in `txhash2txnum` forever as ghost entries pointing to txNums
    // that (post-strict-replay) correspond to canonical txs. Clients hitting a ghost
    // hash would get a silent "not found" (the hash mismatch is caught downstream), so
    // data is not corrupted, but the DB is permanently bloated and query efficiency
    // suffers for affected addresses.
    //
    // Correct fix: treat reorg-caused PhaseC-HistoryIndexBuild failure as equivalent to a hard crash.
    // Leave the `FAST_SYNC_IN_PROGRESS` marker set (it was stamped at launchFastC3Builder
    // and is NOT cleared by fallbackToProgressive), emit an operator-friendly message,
    // and exit the process. The next boot detects the marker via performFastSyncCrashWipe,
    // wipes all fast-sync artifacts including `.paseg` and `fulc2_db`, and re-runs the
    // whole pipeline from the current canonical chain — Phase A+B+C all rebuilt cleanly.
    //
    // Cost: the operator loses ~1–2 hours of Phase A+B work on mainnet (negligible on
    // testnet4/signet). Benefit: no stale ghost entries, no ambiguous-state DB, clear
    // operator-visible recovery path.
    //
    // Non-reorg failures (RPC transport blips, disk issues, OOM) keep the existing
    // strict-replay fallback because Phase B is valid in those cases and strict replay
    // produces correct results.
    auto isReorgCausedFailure = [](const QString &msg) {
        // Match the three families of reorg-caused builder errors:
        //   - "reorg detected: ..." (pre-flight or recovery-failed surface)
        //   - "reorg pre-flight: ..." (pre-flight RPC error / chain swap)
        //   - "reorg recovery: ..." (inner capture/search errors)
        //   - applyFastSyncBlock's updated guard text explicitly names "chain reorg"
        return msg.contains(QLatin1String("reorg"), Qt::CaseInsensitive);
    };
    auto abortAndExitForCrashWipe = [this, restoreNormalWriteMode](const QString &why) {
        Warning() << why;
        Warning() << "[C] Phase B's txhash2txnum entries may contain orphan-chain tx "
                  << "hashes that strict replay cannot overwrite (strict replay starts "
                  << "ABOVE the Phase B checkpoint). Leaving FAST_SYNC_IN_PROGRESS "
                  << "marker set and exiting — on next boot the crash-wipe path will "
                  << "auto-rebuild the fast-sync pipeline from canonical data. Restart "
                  << "Fulcrum to proceed (if docker-compose/systemd auto-restart is "
                  << "enabled, this happens automatically).";
        restoreNormalWriteMode();
        fastSyncPipelineActive = false;
        // Release the builder-level interlock and stop the Controller cleanly. The
        // Qt event loop will drain, Storage destructors run, and the process exits.
        // Exit code 42 is a sentinel that docker-compose's logs make easy to grep
        // for; process supervisors treat any non-zero exit as "needs restart."
        if (auto *app = QCoreApplication::instance())
            app->exit(42);
    };

    if (!ok) {
        const QString fullMsg = QStringLiteral("[C-HistoryIndexBuild] builder reported failure: %1").arg(message);
        if (isReorgCausedFailure(message)) {
            abortAndExitForCrashWipe(fullMsg);
            return;
        }
        fallbackToProgressive(fullMsg);
        return;
    }

    // Chain PhaseC-UtxoBulkLoad synchronously after PhaseC-HistoryIndexBuild. The reader
    // streams from disk; on regtest this is milliseconds, on mainnet 15-30 minutes.
    //
    // Before starting that 5-min+ burn of writes we pre-flight-check that the snapshot base
    // block is still in bitcoind's canonical chain. If it was orphaned by a reorg during
    // PhaseC-HistoryIndexBuild's main scan (the common cause of "unresolved txNum for txhash ... not present
    // in txhash2txnum" failures from UtxoBulkLoad), we abort cleanly and let the restart
    // crash-wipe path auto-rebuild. This saves the UtxoBulkLoad time and avoids the ghost-
    // entry risk that strict-replay fallback wouldn't clean up.
    QByteArray baseHashDisplay(fastSyncState.snapshotBaseBlockHash.size(), Qt::Uninitialized);
    for (int i = 0; i < fastSyncState.snapshotBaseBlockHash.size(); ++i)
        baseHashDisplay[i] = fastSyncState.snapshotBaseBlockHash[fastSyncState.snapshotBaseBlockHash.size() - 1 - i];
    const QString baseHashHex = QString::fromLatin1(baseHashDisplay.toHex());

    Log() << "[C-UtxoBulkLoad] pre-flight: verifying snapshot base block " << baseHashHex
          << " is still canonical before starting bulk load ...";

    // Continuation: runs UtxoBulkLoad + post-check + commit. Called from the pre-check success
    // branch. Kept as a lambda rather than a private method so it can share the already-built
    // helper closures (`restoreNormalWriteMode`, `abortAndExitForCrashWipe`) without plumbing.
    auto proceedToBulkLoadAndCommit = [this, trigger, restoreNormalWriteMode, abortAndExitForCrashWipe, baseHashHex]() {
        QString err;
        if (!runFastC2UtxoBulkLoad(&err)) {
            // Almost always a reorg-during-main-scan symptom: the snapshot references tx hashes
            // that PhaseC-HistoryIndexBuild's `insertForBlock` overwrote with different canonical hashes before
            // the chain was verified stable. Route through the crash-wipe escape hatch — strict-
            // replay fallback would leave Phase B's orphan-chain entries stranded and the DB in
            // an inconsistent state that the operator can't easily detect.
            abortAndExitForCrashWipe(QStringLiteral("[C-UtxoBulkLoad] failed: %1 "
                                                    "(this typically indicates a chain reorg during "
                                                    "the PhaseC-HistoryIndexBuild main scan — the snapshot references "
                                                    "tx hashes that are no longer in txhash2txnum)")
                                         .arg(err));
            return;
        }

        Log() << "[C-ValidateAndCommit] post-check: verifying snapshot base block " << baseHashHex
              << " is still in the main chain ...";

    auto onReorgResult = [this, trigger, restoreNormalWriteMode, abortAndExitForCrashWipe, baseHashHex](const RPC::Message &resp) {
        // Every terminal branch in this callback releases the orchestration interlock AND
        // restores normal CF tuning (compaction catch-up). The happy path (PHASE_C_READY set)
        // transitions control of block downloads back to the state machine's regular flow
        // (tip catch-up via addBlock). The abort branches leave the DB in its current state;
        // the server never serves until a later attempt or a manual operator intervention.
        const QVariantMap m = resp.result().toMap();
        bool ok = false;
        const auto confirmations = m.value(QStringLiteral("confirmations")).toLongLong(&ok);
        if (!ok) {
            Warning() << "[C-ValidateAndCommit] pre-commit: bitcoind returned unparseable 'confirmations' "
                      << "on the base-block getblockheader; aborting fast-sync commit.";
            restoreNormalWriteMode();
            fastSyncPipelineActive = false;
            return;
        }
        if (confirmations < 0) {
            // Reorg race DURING UtxoBulkLoad — rare given the new pre-check catches most of
            // this earlier, but possible if bitcoind reorged during the 5-min bulk-load burn.
            // Route through the crash-wipe escape hatch rather than leaving the DB in a half-
            // committed state that strict replay wouldn't unwind.
            abortAndExitForCrashWipe(QStringLiteral("[C-ValidateAndCommit] post-check: snapshot base "
                                                    "block was orphaned during UtxoBulkLoad window "
                                                    "(confirmations=%1). The PhaseC-HistoryIndexBuild indexes and "
                                                    "PhaseC-UtxoBulkLoad utxoset reflect a dead chain")
                                         .arg(confirmations));
            return;
        }
        QString err;
        if (!storage->commitFastSyncReady(&err)) {
            Warning() << "[C-ValidateAndCommit] commit failed: " << err
                      << ". DB is in an ambiguous state — investigate before retrying.";
            restoreNormalWriteMode();
            fastSyncPipelineActive = false;
            return;
        }
        // Happy path — restore normal CF tuning BEFORE announcing PHASE_C_READY so that the
        // post-commit compaction runs with the fast-sync snapshot's data on disk in a shape
        // the tip-catch-up reads don't have to fight.
        restoreNormalWriteMode();
        // Successful commit — clear the retry sidecar counter so a future crash starts
        // fresh at retry 0. Harmless if the sidecar doesn't exist.
        clearFastSyncRetryCount();
        // Delete progressive-mode build artifacts (phase_a_segments, utxo.dat) unless the
        // operator set keep_phase_build_artifacts / keep_fastsync_snapshot. See Options.h.
        cleanupAfterPhaseCReady();
        Log() << "[C] snapshot fast-sync complete: PHASE_C_READY set at height "
              << fastSyncState.snapshotHeight
              << " (base block confirmed with " << confirmations << " confirmations).";
        // Explicit tip-catch-up handoff banner. The state machine will pick this up on its
        // next poll and dispatch traditional addBlock() downloads for [snapshot+1, tip]; each
        // of those lines is tagged [C-Strict] by the state machine's existing progress path
        // (the tag conflates "strict mode" with "tip catch-up under fast-sync" because they
        // share the same addBlock code; we accept that conflation in the logs since the
        // preceding [C-TipCatchup] banner anchors the context).
        Log() << "[C-TipCatchup] starting: snapshot at " << fastSyncState.snapshotHeight
              << "; tip catch-up via traditional addBlock() will fire on the next state-machine poll.";
        fastSyncPipelineActive = false; // hand off to state machine for tip catch-up
        Q_UNUSED(trigger);
        AGAIN();
    };
        auto onReorgError = [baseHashHex, abortAndExitForCrashWipe](const RPC::Message &resp) {
            abortAndExitForCrashWipe(QStringLiteral("[C-ValidateAndCommit] post-check: getblockheader %1 "
                                                    "returned error: %2 — snapshot base likely orphaned "
                                                    "during UtxoBulkLoad window")
                                         .arg(baseHashHex).arg(resp.errorMessage()));
        };
        auto onReorgFail = [baseHashHex, abortAndExitForCrashWipe](const RPC::Message::Id &, const QString &msg) {
            abortAndExitForCrashWipe(QStringLiteral("[C-ValidateAndCommit] post-check: getblockheader %1 "
                                                    "transport failure: %2 — conservative abort since "
                                                    "we cannot confirm chain canonicity")
                                         .arg(baseHashHex).arg(msg));
        };

        bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockheader"),
                                   QVariantList{baseHashHex, true},
                                   onReorgResult, onReorgError, onReorgFail);
    };
    // End of proceedToBulkLoadAndCommit continuation lambda.

    // Pre-UtxoBulkLoad reorg check — the NEW code. Probes bitcoind for the snapshot base
    // block's current canonicity BEFORE burning the UtxoBulkLoad time. This catches the vast
    // majority of reorg-race cases that would otherwise surface as opaque "unresolved txNum"
    // errors inside UtxoBulkLoad's 5-minute run.
    auto onPreCheckResult = [this, abortAndExitForCrashWipe, proceedToBulkLoadAndCommit, baseHashHex](const RPC::Message &resp) {
        const QVariantMap m = resp.result().toMap();
        bool ok = false;
        const auto confirmations = m.value(QStringLiteral("confirmations")).toLongLong(&ok);
        if (!ok) {
            abortAndExitForCrashWipe(QStringLiteral("[C-UtxoBulkLoad] pre-flight: bitcoind returned "
                                                    "unparseable 'confirmations' on getblockheader(%1) — "
                                                    "cannot verify snapshot base canonicity")
                                         .arg(baseHashHex));
            return;
        }
        if (confirmations < 0) {
            abortAndExitForCrashWipe(QStringLiteral("[C-UtxoBulkLoad] pre-flight: snapshot base block %1 "
                                                    "was orphaned during PhaseC-HistoryIndexBuild main scan "
                                                    "(confirmations=%2) — UtxoBulkLoad would fail with "
                                                    "\"unresolved txNum\" errors")
                                         .arg(baseHashHex).arg(confirmations));
            return;
        }
        Log() << "[C-UtxoBulkLoad] pre-flight OK (" << confirmations
              << " confirmations); starting bulk load ...";
        proceedToBulkLoadAndCommit();
    };
    auto onPreCheckError = [baseHashHex, abortAndExitForCrashWipe](const RPC::Message &resp) {
        abortAndExitForCrashWipe(QStringLiteral("[C-UtxoBulkLoad] pre-flight: getblockheader %1 returned "
                                                "error: %2 — treating as reorg, falling back via crash-wipe")
                                     .arg(baseHashHex).arg(resp.errorMessage()));
    };
    auto onPreCheckFail = [baseHashHex, abortAndExitForCrashWipe](const RPC::Message::Id &, const QString &msg) {
        abortAndExitForCrashWipe(QStringLiteral("[C-UtxoBulkLoad] pre-flight: getblockheader %1 transport "
                                                "failure: %2 — conservative abort")
                                     .arg(baseHashHex).arg(msg));
    };

    bitcoindmgr->submitRequest(this, IdMixin::newId(), QStringLiteral("getblockheader"),
                               QVariantList{baseHashHex, true},
                               onPreCheckResult, onPreCheckError, onPreCheckFail);
}

bool Controller::maybeTransitionToPhaseCReady(const unsigned checkpointHeight, const QStringView trigger)
{
    if (!storage)
        return false;
    if (options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return false;
    if (!storage->isPhaseBReady() || storage->isPhaseCReady())
        return false;
    updatePhaseCProgressForStrictReplay(checkpointHeight, true, QStringLiteral("phase-c-ready"));
    QString failureReason;
    if (!validatePhaseCReadiness(checkpointHeight, &failureReason)) {
        persistPhaseCManifest(kPhaseManifestStateCRunning, checkpointHeight, false, true);
        Warning() << "Phase C readiness transition blocked: " << failureReason;
        return false;
    }
    storage->setPhaseCReady(true);
    // Clear FAST_SYNC_IN_PROGRESS if set — in the in-flight fallback path (fast-sync crashes
    // mid-flight then runPhaseCProgressivePipeline recovers via strict replay), the marker
    // was stamped by launchFastC3Builder but never cleared via commitFastSyncReady. Clearing
    // here ensures the next boot doesn't treat this as an "in-progress crash" and wipe the
    // DB. Also clear the retry sidecar for the same reason.
    if (storage->isFastSyncInProgress())
        storage->setFastSyncInProgress(false);
    clearFastSyncRetryCount();
    // Delete progressive-mode build artifacts (phase_a_segments, utxo.dat if still present)
    // unless operator opted to keep them.
    cleanupAfterPhaseCReady();
    if (!phaseCProgress.active)
        phaseCProgress.active = true;
    phaseCProgress.checkpointHeight = checkpointHeight;
    persistPhaseCManifest(kPhaseManifestStateCReady, checkpointHeight, true, true);
    Log() << "[C] transition: " << kPhaseManifestStateCReady
          << " (checkpoint=" << checkpointHeight
          << ", trigger=" << trigger.toString() << ")"
          << formatBlockDateSuffix(storage.get(), checkpointHeight);
    return true;
}

Controller::PhaseARecoveryCheckpointSummary
Controller::computePhaseARecoveryCheckpoint(std::vector<unsigned> heights, const unsigned baseFloor)
{
    PhaseARecoveryCheckpointSummary out;
    out.inputHeights = heights.size();
    if (heights.empty())
        return out;

    std::sort(heights.begin(), heights.end());
    heights.erase(std::unique(heights.begin(), heights.end()), heights.end());

    out.uniqueHeights = heights.size();
    out.duplicateHeights = out.inputHeights > out.uniqueHeights ? (out.inputHeights - out.uniqueHeights) : 0u;
    out.maxRecoveredHeight = heights.back();

    const auto it = std::lower_bound(heights.begin(), heights.end(), baseFloor);
    qint64 contiguous = qint64(baseFloor) - 1;
    for (auto iter = it; iter != heights.end(); ++iter) {
        const qint64 h = qint64(*iter);
        if (h <= contiguous)
            continue;
        if (h == contiguous + 1) {
            contiguous = h;
            continue;
        }
        out.firstGapHeight = unsigned(contiguous + 1);
        break; // first gap ends contiguous replay range
    }

    if (contiguous >= qint64(baseFloor))
        out.checkpoint = unsigned(contiguous);
    return out;
}

#ifdef ENABLE_TESTS
QByteArray Controller::buildPhaseATestFrame(const unsigned height)
{
    return ::buildPhaseATestFrame(height);
}

Controller::PhaseAFrameRecoverResult Controller::recoverPhaseAFrameFileForTest(const QString &path)
{
    PhaseAFrameRecoverResult out;
    auto stats = recoverPhaseAFrameFile(path, &out.recoveredHeights);
    out.ok = stats.ok;
    out.truncated = stats.truncated;
    out.validBytes = stats.validBytes;
    out.validFrames = stats.validFrames;
    return out;
}
#endif

std::optional<unsigned> Controller::recoverPhaseACheckpointFromSegments()
{
    if (!storage || storage->isPhaseAReady())
        return std::nullopt;
    if (shutdownRequested(&stopFlag))
        return std::nullopt;

    QDir segDir(phaseASegmentDirPath());
    if (!segDir.exists())
        return std::nullopt;

    QStringList files = segDir.entryList({kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, QDir::Files, QDir::Name);
    files.removeDuplicates();
    if (files.isEmpty())
        return std::nullopt;

    const auto fmtBytes = [](const quint64 b) {
        const auto [v, unit] = Util::ScaleBytes(b, "B");
        return QString("%1 %2").arg(QString::number(v, 'f', v < 10.0 ? 2 : 1), unit);
    };
    quint64 totalInputBytes = 0;
    for (const auto &fileName : files) {
        const QFileInfo fi(segDir.filePath(fileName));
        if (fi.exists() && fi.isFile())
            totalInputBytes += quint64(std::max<qint64>(0, fi.size()));
    }
    Log() << "[A-Recovery] scanning " << qulonglong(files.size())
          << " capture files (" << fmtBytes(totalInputBytes) << ") to reconstruct checkpoint ...";

    std::vector<unsigned> heights;
    heights.reserve(1u << 18); // avoid excessive reallocs on large captures
    quint64 totalFrames = 0, totalBytes = 0;
    size_t truncatedFiles = 0, failedFiles = 0;
    quint64 completedInputBytes = 0;
    const double recoveryStartTs = Util::getTimeSecs();
    double lastOverallProgressTs = recoveryStartTs;
    int lastOverallPctBucket = -1;

    for (int idx = 0; idx < files.size(); ++idx) {
        if (shutdownRequested(&stopFlag)) {
            Log() << "[A-Recovery] abort requested during startup scan";
            return std::nullopt;
        }
        const auto &fileName = files.at(idx);
        const auto path = segDir.filePath(fileName);
        const QFileInfo fi(path);
        const quint64 fileSize = quint64(std::max<qint64>(0, fi.size()));
        Log() << "[A-Recovery] [" << (idx + 1) << "/" << files.size() << "] scanning "
              << fileName << " (" << fmtBytes(fileSize) << ") ...";

        auto progressCb = [&](const QString &, const quint64 doneBytes, const quint64 totalBytes, const quint64) {
            if (!totalInputBytes)
                return;
            const quint64 overallDone = std::min(totalInputBytes, completedInputBytes + std::min(doneBytes, totalBytes));
            const double pct = (double(overallDone) * 100.0) / double(totalInputBytes);
            const int pctBucket = int(pct);
            const double now = Util::getTimeSecs();
            if ((now - lastOverallProgressTs) < 2.0 && pctBucket == lastOverallPctBucket)
                return;
            lastOverallProgressTs = now;
            lastOverallPctBucket = pctBucket;

            const double elapsed = std::max(0.001, now - recoveryStartTs);
            const double remainingFrac = std::max(0.0, 100.0 - pct) / std::max(0.1, pct);
            const double etaSecs = elapsed * remainingFrac;
            Log() << "[A-Recovery] progress: " << QString::number(pct, 'f', 1) << "% ("
                  << fmtBytes(overallDone) << "/" << fmtBytes(totalInputBytes)
                  << "), ETA ~" << QString::number(etaSecs, 'f', etaSecs < 120.0 ? 0 : 1) << "s";
        };

        auto stats = recoverPhaseAFrameFile(path, &heights, progressCb, [this] { return shutdownRequested(&stopFlag); });
        if (stats.aborted || shutdownRequested(&stopFlag)) {
            Log() << "[A-Recovery] cancelled while scanning " << fileName;
            return std::nullopt;
        }
        if (!stats.ok) {
            ++failedFiles;
            Warning() << "[A-Recovery] failed file " << fileName;
            completedInputBytes += fileSize;
            continue;
        }
        if (stats.truncated)
            ++truncatedFiles;
        totalFrames += stats.validFrames;
        totalBytes += stats.validBytes;
        completedInputBytes += fileSize;
        Log() << "[A-Recovery] completed " << fileName
              << ", valid_frames=" << qulonglong(stats.validFrames)
              << ", valid_bytes=" << fmtBytes(stats.validBytes)
              << (stats.truncated ? ", tail_truncated=1" : ", tail_truncated=0");
    }
    if (heights.empty())
        return std::nullopt;

    const int tip = storage->latestTip().first;
    const unsigned baseFloor = tip >= 0 ? unsigned(tip + 1) : 0u;
    const auto summary = computePhaseARecoveryCheckpoint(heights, baseFloor);
    // Determinism guard: checkpoint summary should be invariant to input order.
    auto reversed = heights;
    std::reverse(reversed.begin(), reversed.end());
    const auto summaryReversed = computePhaseARecoveryCheckpoint(std::move(reversed), baseFloor);
    if (summary.checkpoint != summaryReversed.checkpoint
        || summary.firstGapHeight != summaryReversed.firstGapHeight
        || summary.maxRecoveredHeight != summaryReversed.maxRecoveredHeight
        || summary.uniqueHeights != summaryReversed.uniqueHeights
        || summary.duplicateHeights != summaryReversed.duplicateHeights) {
        Warning() << "Phase A recovery determinism check failed: checkpoint summaries differ across equivalent inputs";
    }

    Log() << "Phase A recovery scan: files=" << qulonglong(files.size())
          << ", failed=" << qulonglong(failedFiles)
          << ", truncated=" << qulonglong(truncatedFiles)
          << ", frames=" << qulonglong(totalFrames)
          << ", bytes=" << qulonglong(totalBytes)
          << ", base_floor=" << baseFloor
          << ", unique_heights=" << qulonglong(summary.uniqueHeights)
          << ", duplicate_heights=" << qulonglong(summary.duplicateHeights)
          << ", recovered_checkpoint=" << (summary.checkpoint.has_value() ? QString::number(*summary.checkpoint)
                                                                           : QStringLiteral("<none>"));

    if (!summary.checkpoint.has_value())
        return tip >= 0 ? std::make_optional<unsigned>(unsigned(tip)) : std::nullopt;
    if (const auto cp = *summary.checkpoint; cp < baseFloor)
        return tip >= 0 ? std::make_optional<unsigned>(unsigned(tip)) : std::nullopt;

    if (summary.firstGapHeight.has_value() && summary.maxRecoveredHeight.has_value()
        && *summary.maxRecoveredHeight > *summary.checkpoint) {
        Log() << "[A-Recovery] non-contiguous capture detected (gap starts at height "
              << *summary.firstGapHeight << ", max_recovered_height=" << *summary.maxRecoveredHeight
              << "). Resuming from last contiguous checkpoint for correctness.";
    }
    return summary.checkpoint;
}

std::optional<unsigned> Controller::recoverPhaseBCheckpointFromSegments(quint64 *framesProcessedOut,
                                                                        quint64 *txHashesSeenOut)
{
    if (!storage || storage->isPhaseBReady() || !storage->isPhaseAReady())
        return std::nullopt;
    if (shutdownRequested(&stopFlag))
        return std::nullopt;

    QDir segDir(phaseASegmentDirPath());
    if (!segDir.exists())
        return std::nullopt;

    QStringList files = segDir.entryList({kPhaseASegmentFilePattern, kPhaseAShardFilePattern}, QDir::Files, QDir::Name);
    files.removeDuplicates();
    if (files.isEmpty())
        return std::nullopt;

    const auto fmtBytes = [](const quint64 b) {
        const auto [v, unit] = Util::ScaleBytes(b, "B");
        return QString("%1 %2").arg(QString::number(v, 'f', v < 10.0 ? 2 : 1), unit);
    };

    quint64 totalInputBytes = 0;
    for (const auto &fileName : files) {
        const QFileInfo fi(segDir.filePath(fileName));
        if (fi.exists() && fi.isFile())
            totalInputBytes += quint64(std::max<qint64>(0, fi.size()));
    }
    Log() << "[B-Recovery] scanning " << qulonglong(files.size())
          << " Phase A capture files (" << fmtBytes(totalInputBytes) << ") to reconstruct B checkpoint ...";

    std::vector<unsigned> heights;
    heights.reserve(1u << 18);
    quint64 totalFrames = 0, totalBytes = 0, txHashesSeen = 0;
    size_t truncatedFiles = 0, failedFiles = 0;
    quint64 completedInputBytes = 0;
    const double recoveryStartTs = Util::getTimeSecs();
    double lastOverallProgressTs = recoveryStartTs;
    int lastOverallPctBucket = -1;

    for (int idx = 0; idx < files.size(); ++idx) {
        if (shutdownRequested(&stopFlag)) {
            Log() << "[B-Recovery] abort requested during startup scan";
            return std::nullopt;
        }
        const auto &fileName = files.at(idx);
        const auto path = segDir.filePath(fileName);
        const QFileInfo fi(path);
        const quint64 fileSize = quint64(std::max<qint64>(0, fi.size()));
        Log() << "[B-Recovery] [" << (idx + 1) << "/" << files.size() << "] scanning "
              << fileName << " (" << fmtBytes(fileSize) << ") ...";

        auto progressCb = [&](const QString &, const quint64 doneBytes, const quint64 totalBytesInFile, const quint64) {
            if (!totalInputBytes)
                return;
            const quint64 overallDone = std::min(totalInputBytes, completedInputBytes + std::min(doneBytes, totalBytesInFile));
            const double pct = (double(overallDone) * 100.0) / double(totalInputBytes);
            const int pctBucket = int(pct);
            const double now = Util::getTimeSecs();
            if ((now - lastOverallProgressTs) < 2.0 && pctBucket == lastOverallPctBucket)
                return;
            lastOverallProgressTs = now;
            lastOverallPctBucket = pctBucket;
            const double elapsed = std::max(0.001, now - recoveryStartTs);
            const double remainingFrac = std::max(0.0, 100.0 - pct) / std::max(0.1, pct);
            const double etaSecs = elapsed * remainingFrac;
            Log() << "[B-Recovery] progress: " << QString::number(pct, 'f', 1) << "% ("
                  << fmtBytes(overallDone) << "/" << fmtBytes(totalInputBytes)
                  << "), ETA ~" << QString::number(etaSecs, 'f', etaSecs < 120.0 ? 0 : 1) << "s";
        };

        auto frameMetaCb = [&](const unsigned, const quint32 nTx) {
            txHashesSeen += quint64(nTx);
        };

        const auto stats = recoverPhaseAFrameFile(path, &heights, progressCb, [this] { return shutdownRequested(&stopFlag); }, frameMetaCb);
        if (stats.aborted || shutdownRequested(&stopFlag)) {
            Log() << "[B-Recovery] cancelled while scanning " << fileName;
            return std::nullopt;
        }
        if (!stats.ok) {
            ++failedFiles;
            Warning() << "[B-Recovery] failed file " << fileName;
            completedInputBytes += fileSize;
            continue;
        }
        if (stats.truncated)
            ++truncatedFiles;
        totalFrames += stats.validFrames;
        totalBytes += stats.validBytes;
        completedInputBytes += fileSize;
        Log() << "[B-Recovery] completed " << fileName
              << ", valid_frames=" << qulonglong(stats.validFrames)
              << ", valid_bytes=" << fmtBytes(stats.validBytes)
              << (stats.truncated ? ", tail_truncated=1" : ", tail_truncated=0");
    }

    if (heights.empty())
        return std::nullopt;

    constexpr unsigned baseFloor = 0u;
    const auto summary = computePhaseARecoveryCheckpoint(heights, baseFloor);
    auto reversed = heights;
    std::reverse(reversed.begin(), reversed.end());
    const auto summaryReversed = computePhaseARecoveryCheckpoint(std::move(reversed), baseFloor);
    if (summary.checkpoint != summaryReversed.checkpoint
        || summary.firstGapHeight != summaryReversed.firstGapHeight
        || summary.maxRecoveredHeight != summaryReversed.maxRecoveredHeight
        || summary.uniqueHeights != summaryReversed.uniqueHeights
        || summary.duplicateHeights != summaryReversed.duplicateHeights) {
        Warning() << "[B-Recovery] determinism check failed: checkpoint summaries differ across equivalent inputs";
    }

    Log() << "[B-Recovery] scan: files=" << qulonglong(files.size())
          << ", failed=" << qulonglong(failedFiles)
          << ", truncated=" << qulonglong(truncatedFiles)
          << ", frames=" << qulonglong(totalFrames)
          << ", bytes=" << qulonglong(totalBytes)
          << ", base_floor=" << baseFloor
          << ", unique_heights=" << qulonglong(summary.uniqueHeights)
          << ", duplicate_heights=" << qulonglong(summary.duplicateHeights)
          << ", tx_hashes_seen=" << qulonglong(txHashesSeen)
          << ", recovered_checkpoint=" << (summary.checkpoint.has_value() ? QString::number(*summary.checkpoint)
                                                                           : QStringLiteral("<none>"));

    if (framesProcessedOut)
        *framesProcessedOut = totalFrames;
    if (txHashesSeenOut)
        *txHashesSeenOut = txHashesSeen;

    if (!summary.checkpoint.has_value())
        return std::nullopt;

    if (summary.firstGapHeight.has_value() && summary.maxRecoveredHeight.has_value()
        && *summary.maxRecoveredHeight > *summary.checkpoint) {
        Log() << "[B-Recovery] non-contiguous capture detected (gap starts at height "
              << *summary.firstGapHeight << ", max_recovered_height=" << *summary.maxRecoveredHeight
              << "). Resuming from last contiguous checkpoint for correctness.";
    }
    return summary.checkpoint;
}

bool Controller::shouldUseProgressivePhaseAFastPath() const
{
    // Progressive Phase A append-only capture runs until PHASE_B_READY. Once Phase B is ready,
    // Progressive mode dispatches the snapshot-fast-sync Phase C pipeline.
    return options->progressiveBootMode == Options::ProgressiveBootMode::Progressive
           && bool(storage)
           && !storage->isPhaseBReady();
}

bool Controller::isProgressivePhaseACaughtUpTo(const int daemonTipHeight) const
{
    if (daemonTipHeight < 0
        || options->progressiveBootMode != Options::ProgressiveBootMode::Progressive)
        return false;
    const auto cp = phaseAManifestCheckpointHeight();
    return cp.has_value() && int(*cp) >= daemonTipHeight;
}

void Controller::loadPhaseAManifestFromDisk()
{
    QVariantMap manifest{
        { "schema_version", kPhaseManifestSchemaVersion },
        { "phase", "A" },
        { "state", kPhaseManifestStateBootstrap },
        { "phase_a_ready", false },
        { "phase_a_checkpoint_trusted", false },
    };
    const QString path = phaseAManifestPath();
    if (QFile::exists(path)) {
        QFile file(path);
        if (file.open(QIODevice::ReadOnly)) {
            QJsonParseError err;
            const auto doc = QJsonDocument::fromJson(file.readAll(), &err);
            if (err.error == QJsonParseError::NoError && doc.isObject()) {
                manifest = doc.toVariant().toMap();
            } else {
                Warning() << "Unable to parse " << path << ": " << err.errorString()
                          << ". Re-initializing progressive phase manifest.";
            }
        } else {
            Warning() << "Unable to read " << path << ": " << file.errorString()
                      << ". Re-initializing progressive phase manifest.";
        }
    }

    if (!manifest.contains("schema_version"))
        manifest["schema_version"] = kPhaseManifestSchemaVersion;
    if (!manifest.contains("phase"))
        manifest["phase"] = "A";
    if (!manifest.contains("state"))
        manifest["state"] = kPhaseManifestStateBootstrap;
    if (!manifest.contains("phase_a_ready"))
        manifest["phase_a_ready"] = false;
    if (!manifest.contains("phase_a_checkpoint_trusted"))
        manifest["phase_a_checkpoint_trusted"] = false;

    // Reconcile with durable readiness markers. In progressive mode, phase_a_checkpoint_height may legitimately
    // be ahead of storage tip while Phase A is still running.
    const auto tip = storage->latestTip().first;
    bool cpOk = false;
    const auto cp = manifest.value("phase_a_checkpoint_height").toLongLong(&cpOk);
    if (!cpOk || cp < 0)
        manifest.remove("phase_a_checkpoint_height");
    const bool phaseAReady = storage->isPhaseAReady();
    manifest["phase_a_ready"] = phaseAReady;
    if (phaseAReady) {
        manifest["state"] = kPhaseManifestStateReady;
        // On RESUME, do NOT overwrite the disk-loaded checkpoint with
        // `storage->latestTip()`. The tip reflects HistoryIndexBuild's
        // PARTIAL progress (e.g. h=73064 when killed mid-run) — far below
        // Phase A's true endpoint (h=301588 in the signet smoke). The disk
        // value was authoritatively written at PHASE_A_READY transition by
        // the prior run; preserving it is correct.
        // [C-SnapshotAcquisition] reads `phase_a_checkpoint_height` for its
        // gap-fill check; clobbering with the partial tip caused the gap-
        // fill to dispatch a doomed RPC chain spanning the entire
        // [tip, snapshotBaseHeight] range, ultimately routing through the
        // strict-replay fallback.
        if (fastSyncResumeContext.has_value()) {
            // If the manifest somehow lost the checkpoint (corruption /
            // missing field) but resume claims it's valid, fall through to
            // the legacy reconcile to give us SOMETHING. The
            // [C-SnapshotAcquisition] gap-fill will still fire in that case
            // and likely fail, but at least the next-boot crash-wipe will
            // recover cleanly.
            if (!manifest.contains("phase_a_checkpoint_height")) {
                if (tip >= 0)
                    manifest["phase_a_checkpoint_height"] = qlonglong(tip);
            }
            manifest["phase_a_checkpoint_trusted"] = true;
        } else if (tip >= 0) {
            manifest["phase_a_checkpoint_height"] = qlonglong(tip);
            manifest["phase_a_checkpoint_trusted"] = true;
        }
    } else {
        manifest["phase_a_checkpoint_trusted"] = false;
    }

    std::lock_guard g(phaseAManifestMut);
    phaseAManifestCache = std::move(manifest);
}

void Controller::persistPhaseAManifest(const QString &state, const std::optional<unsigned> checkpointHeight,
                                       const bool phaseAReady, const bool forceWrite)
{
    if (phaseASegmentCapture.enabled
        && (forceWrite || checkpointHeight.has_value())
        && !flushPhaseASegmentCaptureFile()) {
        Warning() << "Failed to flush Phase A segment prior to manifest checkpoint write";
    }

    QVariantMap toWrite;
    {
        std::lock_guard g(phaseAManifestMut);
        toWrite = phaseAManifestCache;
    }
    if (toWrite.isEmpty()) {
        toWrite = QVariantMap{
            { "schema_version", kPhaseManifestSchemaVersion },
            { "phase", "A" },
        };
    }
    toWrite["schema_version"] = kPhaseManifestSchemaVersion;
    toWrite["phase"] = "A";
    toWrite["state"] = state;
    toWrite["phase_a_ready"] = phaseAReady;
    // Trusted checkpoint means Phase A reached READY cleanly with an explicit checkpoint.
    // This allows Phase B to safely skip expensive full segment recovery scans.
    toWrite["phase_a_checkpoint_trusted"] =
        (state == kPhaseManifestStateReady && phaseAReady && checkpointHeight.has_value());
    if (checkpointHeight.has_value())
        toWrite["phase_a_checkpoint_height"] = qulonglong(*checkpointHeight);
    const auto tip = storage ? storage->latestTip().first : -1;
    if (tip >= 0)
        toWrite["storage_tip_height"] = qlonglong(tip);
    if (phaseASegmentCapture.enabled) {
        toWrite["phase_a_segment_file"] = phaseASegmentFilePath();
        toWrite["phase_a_segment_bytes"] = qulonglong(phaseASegmentCapture.bytesWritten);
        toWrite["phase_a_segment_frames"] = qulonglong(phaseASegmentCapture.framesWritten);
    }
    toWrite["updated_at_utc"] = QDateTime::currentDateTimeUtc().toString(Qt::ISODateWithMs);

    QVariantMap oldCache;
    {
        std::lock_guard g(phaseAManifestMut);
        oldCache = phaseAManifestCache;
    }
    if (!forceWrite && oldCache == toWrite)
        return;

    QSaveFile sf(phaseAManifestPath());
    if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
        Warning() << "Unable to open phase manifest for writing: " << sf.fileName() << ": " << sf.errorString();
        return;
    }
    const auto json = QJsonDocument::fromVariant(toWrite).toJson(QJsonDocument::Indented);
    if (sf.write(json) != json.size() || !sf.commit()) {
        Warning() << "Unable to persist phase manifest: " << sf.fileName() << ": " << sf.errorString();
        return;
    }
    {
        std::lock_guard g(phaseAManifestMut);
        phaseAManifestCache = std::move(toWrite);
    }

    // On the first PHASE_A_READY transition (and idempotent re-writes), stamp
    // the derived prefix-sum + hash artefact to disk. See `phaseADerivedPath`
    // doc-comment: this decouples Phase C from the `.paseg` lifecycle so `.paseg`
    // can be deleted at PHASE_B_READY rather than PHASE_C_READY, and resume
    // from a mid-Phase-C checkpoint (enhancements/04) can load the tables
    // directly without a segment scan.
    if (state == kPhaseManifestStateReady && phaseAReady && checkpointHeight.has_value()) {
        writePhaseADerivedIfAbsent(*checkpointHeight);
    }
}

QString Controller::phaseASegmentDirPath() const
{
    return options->datadir + QDir::separator() + kPhaseASegmentDirName;
}

QString Controller::phaseASegmentFilePath(const quint32 segmentIndex) const
{
    return phaseASegmentDirPath() + QDir::separator()
           + QStringLiteral("segment-%1.paseg").arg(segmentIndex, 6, 10, QLatin1Char('0'));
}

QString Controller::phaseASegmentFilePath() const
{
    return phaseASegmentFilePath(phaseASegmentCapture.segmentIndex);
}

bool Controller::recoverPhaseASegmentCapture()
{
    QFile file(phaseASegmentFilePath());
    if (!file.exists()) {
        if (!file.open(QIODevice::WriteOnly)) {
            Warning() << "Unable to create Phase A segment file: " << file.fileName() << ": " << file.errorString();
            return false;
        }
        file.close();
    }
    const auto stats = recoverPhaseAFrameFile(phaseASegmentFilePath(), nullptr);
    if (!stats.ok)
        return false;
    if (stats.truncated) {
        Warning() << "Phase A segment had partial/corrupt tail; truncated to " << qulonglong(stats.validBytes)
                  << " bytes";
    }
    phaseASegmentCapture.bytesWritten = stats.validBytes;
    phaseASegmentCapture.framesWritten = stats.validFrames;
    phaseASegmentCapture.bytesSinceLastFlush = 0;
    return true;
}

bool Controller::ensurePhaseASegmentActiveFile()
{
    if (phaseASegmentCapture.activeFile && phaseASegmentCapture.activeFile->isOpen())
        return true;
    phaseASegmentCapture.activeFile = std::make_unique<QFile>(phaseASegmentFilePath());
    auto &file = *phaseASegmentCapture.activeFile;
    if (!file.open(QIODevice::ReadWrite)) {
        Warning() << "Unable to open Phase A segment for append: " << file.fileName() << ": " << file.errorString();
        phaseASegmentCapture.activeFile.reset();
        return false;
    }
    if (!file.seek(qint64(phaseASegmentCapture.bytesWritten))) {
        Warning() << "Unable to seek Phase A segment for append: " << file.fileName() << ": " << file.errorString();
        phaseASegmentCapture.activeFile.reset();
        return false;
    }
    return true;
}

bool Controller::flushPhaseASegmentCaptureFile()
{
    if (!phaseASegmentCapture.activeFile || !phaseASegmentCapture.activeFile->isOpen()) {
        phaseASegmentCapture.bytesSinceLastFlush = 0;
        return true;
    }
    const double t0 = Util::getTimeSecs();
    if (!phaseASegmentCapture.activeFile->flush()) {
        Warning() << "Unable to flush Phase A segment file: " << phaseASegmentCapture.activeFile->fileName()
                  << ": " << phaseASegmentCapture.activeFile->errorString();
        return false;
    }
    const auto flushMsec = unsigned(std::max(0.0, (Util::getTimeSecs() - t0) * 1000.0));
    if (shouldUseProgressivePhaseAFastPath()) {
        // Adaptive backpressure for the download workers while Phase A is in append-only capture mode.
        if (flushMsec >= 250u) {
            phaseAAdaptiveBacklogCap.store(kPhaseAAdaptiveBacklogCapHighPressure, std::memory_order_relaxed);
            phaseAAdaptiveExtraThrottleMsec.store(kPhaseAAdaptiveExtraThrottleHighPressureMsec, std::memory_order_relaxed);
        } else if (flushMsec >= 120u) {
            phaseAAdaptiveBacklogCap.store(kPhaseAAdaptiveBacklogCapMediumPressure, std::memory_order_relaxed);
            phaseAAdaptiveExtraThrottleMsec.store(kPhaseAAdaptiveExtraThrottleMediumPressureMsec, std::memory_order_relaxed);
        } else {
            phaseAAdaptiveBacklogCap.store(0u, std::memory_order_relaxed);
            phaseAAdaptiveExtraThrottleMsec.store(0u, std::memory_order_relaxed);
        }
    } else {
        phaseAAdaptiveBacklogCap.store(0u, std::memory_order_relaxed);
        phaseAAdaptiveExtraThrottleMsec.store(0u, std::memory_order_relaxed);
    }
    phaseASegmentCapture.bytesSinceLastFlush = 0;
    return true;
}

bool Controller::initPhaseASegmentCapture()
{
    phaseASegmentCapture = {};
    phaseAAdaptiveExtraThrottleMsec.store(0u, std::memory_order_relaxed);
    phaseAAdaptiveBacklogCap.store(0u, std::memory_order_relaxed);
    QDir dir;
    if (!dir.mkpath(phaseASegmentDirPath())) {
        Warning() << "Unable to create Phase A segment directory: " << phaseASegmentDirPath();
        return false;
    }
    {
        QDir segDir(phaseASegmentDirPath());
        const auto files = segDir.entryList({kPhaseASegmentFilePattern}, QDir::Files, QDir::Name);
        quint32 maxIndex = 0;
        for (const auto &f : files) {
            if (const auto idx = parsePhaseASegmentIndex(f); idx.has_value() && *idx > maxIndex)
                maxIndex = *idx;
        }
        phaseASegmentCapture.segmentIndex = maxIndex ? maxIndex : 1u;
    }
    if (!recoverPhaseASegmentCapture())
        return false;
    if (!ensurePhaseASegmentActiveFile())
        return false;
    phaseASegmentCapture.enabled = true;
    return true;
}

bool Controller::appendPhaseASegmentRecord(const PreProcessedBlockPtr &ppb)
{
    if (!ppb || !phaseASegmentCapture.enabled)
        return true;
    const QByteArray frame = buildPhaseAFrame(*ppb);
    if (phaseASegmentCapture.bytesWritten
        && phaseASegmentCapture.bytesWritten + quint64(frame.size()) > kPhaseASegmentMaxBytes) {
        if (!flushPhaseASegmentCaptureFile()) {
            phaseASegmentCapture.enabled = false;
            return false;
        }
        phaseASegmentCapture.activeFile.reset();
        ++phaseASegmentCapture.segmentIndex;
        phaseASegmentCapture.bytesWritten = 0;
        phaseASegmentCapture.framesWritten = 0;
        phaseASegmentCapture.bytesSinceLastFlush = 0;
    }
    if (!ensurePhaseASegmentActiveFile()) {
        phaseASegmentCapture.enabled = false;
        return false;
    }
    const auto written = phaseASegmentCapture.activeFile->write(frame);
    if (written != frame.size()) {
        Warning() << "Unable to append full Phase A frame (wanted " << frame.size() << ", wrote " << written << ")";
        phaseASegmentCapture.enabled = false;
        return false;
    }
    phaseASegmentCapture.bytesWritten += quint64(frame.size());
    ++phaseASegmentCapture.framesWritten;
    phaseASegmentCapture.bytesSinceLastFlush += quint64(frame.size());
    if (phaseASegmentCapture.bytesSinceLastFlush >= kPhaseAFlushEveryBytes && !flushPhaseASegmentCaptureFile()) {
        phaseASegmentCapture.enabled = false;
        return false;
    }
    return true;
}

QString Controller::phaseAShardFilePath(const size_t shard) const
{
    return phaseASegmentDirPath() + QStringLiteral("/segment-shard-%1.paseg").arg(qulonglong(shard), 2, 10, QLatin1Char('0'));
}

void Controller::resetPhaseAFastCapture()
{
    auto &fc = phaseAFastCapture;
    {
        std::lock_guard g(fc.queueMut);
        fc.stopWorkers = true;
    }
    fc.queueCv.notify_all();
    fc.slotsCv.notify_all();
    for (auto &th : fc.workers) {
        if (th.joinable())
            th.join();
    }
    fc.workers.clear();
    for (auto &shPtr : fc.shards) {
        if (!shPtr || !shPtr->file)
            continue;
        std::lock_guard g(shPtr->mut);
        if (shPtr->file->isOpen() && !shPtr->file->flush()) {
            Warning() << "Unable to flush Phase A shard file: " << shPtr->file->fileName()
                      << ": " << shPtr->file->errorString();
        }
        shPtr->file.reset();
        shPtr->bytesSinceFlush = 0;
    }
    fc.enabled = false;
    fc.baseHeight = fc.endHeight = fc.totalBlocks = fc.completedBlocks = 0;
    fc.contiguousHeight = -1;
    fc.shardCount = 0;
    fc.maxInFlight = 0;
    fc.minInFlight = 0;
    fc.inFlightTarget = 0;
    fc.maxQueuedBytes = 0u;
    fc.seen.clear();
    fc.shards.clear();
    {
        std::lock_guard g(fc.queueMut);
        fc.queue.clear();
        fc.stopWorkers = false;
        fc.activeJobs = 0u;
        fc.queuedBytes = 0u;
        fc.appendLatencyEwmaMsec = 0.0;
        fc.decodeLatencyEwmaMsec = 0.0;
        fc.haveAppendLatencySample = false;
        fc.haveDecodeLatencySample = false;
        fc.adjustCounter = 0u;
        fc.adaptivePressureLevel = 0u;
        fc.lastLoggedInFlightTarget = 0;
        fc.lastBackpressureHeightLogged = std::numeric_limits<unsigned>::max();
        fc.lastDrainBlockedHeightLogged = std::numeric_limits<unsigned>::max();
        fc.lastDrainBlockedLogMsec = 0;
    }
    phaseAFastCaptureQueuedBytesAtomic.store(0u, std::memory_order_relaxed);
}

void Controller::initPhaseAFastCapture(const unsigned baseHeight, const unsigned endHeight)
{
    resetPhaseAFastCapture();

    if (endHeight < baseHeight)
        return;

    auto &fc = phaseAFastCapture;
    fc.baseHeight = baseHeight;
    fc.endHeight = endHeight;
    fc.totalBlocks = endHeight - baseHeight + 1u;
    fc.completedBlocks = 0u;
    fc.contiguousHeight = qint64(baseHeight) - 1; // signed sentinel avoids baseHeight=0 underflow
    const auto workerThreads = std::max(1, options ? options->workerThreads : 1);
    const auto autoShardTarget = std::max<size_t>(1u,
                                                  std::min<size_t>(size_t(workerThreads),
                                                                   size_t(kPhaseAFastCaptureAutoShardCap)));
    const auto configuredShards = options ? size_t(options->phaseAShards) : size_t(0u);
    const auto configuredInFlightMax = options ? int(options->phaseAInFlight) : int(Options::defaultPhaseAInFlight);
    const auto configuredInFlightMin = options ? int(options->phaseAInFlightMinAuto) : int(Options::defaultPhaseAInFlightMin);
    const bool inFlightMaxWasConfigured = options && options->phaseAInFlight != Options::defaultPhaseAInFlight;
    const bool inFlightMinWasConfigured = options && options->phaseAInFlightMinAuto != Options::defaultPhaseAInFlightMin;
    fc.shardCount = configuredShards ? configuredShards : autoShardTarget;
    fc.maxInFlight = std::max(1, configuredInFlightMax);
    const int autoMin = std::max(1, std::min(fc.maxInFlight, workerThreads * 2));
    fc.minInFlight = configuredInFlightMin > 0 ? std::min(fc.maxInFlight, std::max(1, configuredInFlightMin)) : autoMin;
    fc.inFlightTarget = fc.maxInFlight;
    fc.maxQueuedBytes = size_t(options ? options->phaseAQueueBytesMiB : Options::defaultPhaseAQueueBytesMiB) * 1024ull * 1024ull;
    fc.seen.assign(fc.totalBlocks, 0u);
    fc.shards.reserve(fc.shardCount);
    for (size_t i = 0; i < fc.shardCount; ++i)
        fc.shards.emplace_back(std::make_unique<PhaseAFastCaptureState::ShardWriter>());
    const auto workerCt = std::max<size_t>(1u, std::min<size_t>(size_t(workerThreads), fc.shardCount));
    fc.workers.reserve(workerCt);
    for (size_t i = 0; i < workerCt; ++i) {
        fc.workers.emplace_back([this] { phaseAFastCaptureWorkerLoop(); });
    }
    if (!QDir().mkpath(phaseASegmentDirPath()))
        Warning() << "Unable to create Phase A segment directory for sharded capture: " << phaseASegmentDirPath();
    fc.enabled = true;
    Log() << "[A-BlockCapture] sharded capture enabled: shards=" << qulonglong(fc.shardCount)
          << (configuredShards ? " (configured)" : " (auto)")
          << ", auto_shard_target=" << qulonglong(autoShardTarget)
          << ", worker_threads=" << workerThreads
          << ", capture_workers=" << qulonglong(workerCt)
          << ", inflight_target=" << fc.inFlightTarget
          << ", inflight_max=" << fc.maxInFlight
          << ", inflight_min=" << fc.minInFlight
          << ", queue_bytes_max=" << qulonglong(fc.maxQueuedBytes)
          << ", inflight_max_source=" << (inFlightMaxWasConfigured ? "configured" : "default")
          << ", inflight_min_source=" << (inFlightMinWasConfigured ? "configured" : "auto")
          << ", range=" << baseHeight << " -> " << endHeight;
}

bool Controller::appendPhaseAShardFrame(const size_t shard, const QByteArray &frame)
{
    auto &fc = phaseAFastCapture;
    if (!fc.enabled || shard >= fc.shards.size() || !fc.shards[shard])
        return false;
    auto &sh = *fc.shards[shard];
    std::lock_guard g(sh.mut);
    if (!sh.file) {
        sh.file = std::make_unique<QFile>(phaseAShardFilePath(shard));
        if (!sh.file->open(QIODevice::ReadWrite | QIODevice::Append)) {
            Warning() << "Unable to open Phase A shard file for append: " << sh.file->fileName()
                      << ": " << sh.file->errorString();
            sh.file.reset();
            return false;
        }
    }
    const auto written = sh.file->write(frame);
    if (written != frame.size()) {
        Warning() << "Unable to append full Phase A shard frame to " << sh.file->fileName()
                  << " (wanted " << frame.size() << ", wrote " << written << ")";
        return false;
    }
    sh.bytesSinceFlush += quint64(frame.size());
    if (sh.bytesSinceFlush >= kPhaseAFlushEveryBytes) {
        if (!sh.file->flush()) {
            Warning() << "Unable to flush Phase A shard file: " << sh.file->fileName()
                      << ": " << sh.file->errorString();
            return false;
        }
        sh.bytesSinceFlush = 0;
    }
    return true;
}

void Controller::phaseAFastCaptureWorkerLoop()
{
    auto &fc = phaseAFastCapture;
    for (;;) {
        PhaseAFastCaptureState::Job job;
        {
            std::unique_lock lk(fc.queueMut);
            fc.queueCv.wait(lk, [&] { return fc.stopWorkers || !fc.queue.empty(); });
            if (fc.stopWorkers && fc.queue.empty())
                return;
            job = std::move(fc.queue.front());
            fc.queue.pop_front();
            ++fc.activeJobs;
            const size_t sz = (job.source == PhaseAFastCaptureState::Job::Source::RawFetched)
                                  ? size_t(job.rawBlock.size())
                                  : size_t(job.frame.size());
            fc.queuedBytes = fc.queuedBytes > sz ? (fc.queuedBytes - sz) : 0u;
            phaseAFastCaptureQueuedBytesAtomic.store(fc.queuedBytes, std::memory_order_relaxed);
        }

        bool ok = false;
        size_t nTx = job.nTx, nIns = job.nIns, nOuts = job.nOuts, nSH = job.nSH;
        size_t rawBlockSizeBytes = job.rawBlockSizeBytes;
        std::optional<quint32> blockTimeUnix = job.blockTimeUnix;
        QByteArray frame = std::move(job.frame);
        double decodeMsec = 0.0;
        double appendMsec = 0.0;
        try {
            if (job.source == PhaseAFastCaptureState::Job::Source::RawFetched) {
                const double tDecode0 = Util::getTimeSecs();
                Controller::PhaseABlockData raw;
                raw.height = job.height;
                raw.hash = job.hash;
                raw.rawBlock = std::move(job.rawBlock);
                raw.rawBlockSizeBytes = rawBlockSizeBytes ? rawBlockSizeBytes : size_t(raw.rawBlock.size());
                rawBlockSizeBytes = raw.rawBlockSizeBytes;
                if (!buildPhaseAFrameFromRawBlock(raw, isSegWitCoin(), isMimbleWimbleCoin(), isBCHCoin(),
                                                  &frame, &nTx, &nIns, &nOuts, &nSH, &blockTimeUnix)) {
                    throw std::runtime_error(QString("Phase A raw block decode/pack failed at height %1")
                                             .arg(raw.height).toStdString());
                }
                decodeMsec = std::max(0.0, (Util::getTimeSecs() - tDecode0) * 1000.0);
            }
            const double tAppend0 = Util::getTimeSecs();
            ok = appendPhaseAShardFrame(job.shard, frame);
            appendMsec = std::max(0.0, (Util::getTimeSecs() - tAppend0) * 1000.0);
        } catch (const std::exception &e) {
            Warning() << "Phase A worker exception at height " << job.height << ": " << e.what();
            ok = false;
        }

        {
            std::lock_guard g(fc.queueMut);
            if (fc.activeJobs)
                --fc.activeJobs;
        }
        fc.slotsCv.notify_all();

        Util::AsyncOnObject(this, [this, ok, height = job.height, nTx, nIns, nOuts, nSH, rawBlockSizeBytes, decodeMsec, appendMsec, blockTimeUnix] {
            onPhaseAFastCaptureComplete(ok, height, nTx, nIns, nOuts, nSH, rawBlockSizeBytes, decodeMsec, appendMsec, blockTimeUnix);
        }, 0, Qt::TimerType::PreciseTimer);
    }
}

bool Controller::enqueuePhaseAFastCapture(const PreProcessedBlockPtr &ppb)
{
    if (!ppb || !sm || !phaseAFastCapture.enabled)
        return false;

    auto &fc = phaseAFastCapture;
    PhaseAFastCaptureState::Job job;
    job.height = ppb->height;
    job.nTx = ppb->txInfos.size();
    job.nIns = ppb->inputs.size();
    job.nOuts = ppb->outputs.size();
    job.nSH = ppb->hashXAggregated.size();
    job.rawBlockSizeBytes = ppb->sizeBytes;
    job.blockTimeUnix = quint32(ppb->header.nTime);
    job.shard = fc.shardCount ? (size_t(job.height) % fc.shardCount) : 0u;
    job.frame = buildPhaseAFrame(*ppb);

    std::lock_guard lk(fc.queueMut);
    if (fc.stopWorkers || !fc.enabled)
        return false;
    const size_t pending = fc.queue.size() + fc.activeJobs;
    const size_t jobBytes = size_t(job.frame.size());
    const bool queueBytesOk = fc.maxQueuedBytes == 0u || (fc.queuedBytes + jobBytes) <= fc.maxQueuedBytes;
    if (pending >= size_t(std::max(1, fc.inFlightTarget)) || !queueBytesOk) {
        if (job.height != fc.lastBackpressureHeightLogged) {
            fc.lastBackpressureHeightLogged = job.height;
            Log() << "Phase A queue backpressure (preprocessed): height=" << job.height
                  << ", pending=" << qulonglong(pending)
                  << ", target=" << fc.inFlightTarget
                  << ", queued_bytes=" << qulonglong(fc.queuedBytes)
                  << ", queue_cap_bytes=" << qulonglong(fc.maxQueuedBytes);
        }
        return false;
    }
    fc.queuedBytes += size_t(job.frame.size());
    phaseAFastCaptureQueuedBytesAtomic.store(fc.queuedBytes, std::memory_order_relaxed);
    fc.queue.push_back(std::move(job));
    fc.queueCv.notify_one();
    return true;
}

bool Controller::enqueuePhaseAFastCapture(const Controller::PhaseABlockDataPtr &rawBlockData)
{
    if (!rawBlockData || !sm || !phaseAFastCapture.enabled)
        return false;

    auto &fc = phaseAFastCapture;
    PhaseAFastCaptureState::Job job;
    job.source = PhaseAFastCaptureState::Job::Source::RawFetched;
    job.height = rawBlockData->height;
    job.hash = rawBlockData->hash;
    job.rawBlock = rawBlockData->rawBlock;
    job.rawBlockSizeBytes = rawBlockData->rawBlockSizeBytes ? rawBlockData->rawBlockSizeBytes
                                                            : size_t(rawBlockData->rawBlock.size());
    job.shard = fc.shardCount ? (size_t(job.height) % fc.shardCount) : 0u;

    std::lock_guard lk(fc.queueMut);
    if (fc.stopWorkers || !fc.enabled)
        return false;
    const size_t pending = fc.queue.size() + fc.activeJobs;
    const size_t jobBytes = size_t(job.rawBlock.size());
    const bool queueBytesOk = fc.maxQueuedBytes == 0u || (fc.queuedBytes + jobBytes) <= fc.maxQueuedBytes;
    if (pending >= size_t(std::max(1, fc.inFlightTarget)) || !queueBytesOk) {
        if (job.height != fc.lastBackpressureHeightLogged) {
            fc.lastBackpressureHeightLogged = job.height;
            Log() << "Phase A queue backpressure (raw): height=" << job.height
                  << ", pending=" << qulonglong(pending)
                  << ", target=" << fc.inFlightTarget
                  << ", queued_bytes=" << qulonglong(fc.queuedBytes)
                  << ", queue_cap_bytes=" << qulonglong(fc.maxQueuedBytes);
        }
        return false;
    }
    fc.queuedBytes += size_t(job.rawBlock.size());
    phaseAFastCaptureQueuedBytesAtomic.store(fc.queuedBytes, std::memory_order_relaxed);
    fc.queue.push_back(std::move(job));
    fc.queueCv.notify_one();
    return true;
}

void Controller::startup()
{
    /// Note: we tried doing this using AsyncOnObject rather than a signal/slot connection, but on Linux at least those
    /// events arrive AFTER the signal/slot events do.  So in order to make sure putBlock arrives BEFORE the
    /// DownloadBlocksTask completes, we have to do this. On Windows and MacOS this was not an issue, just on Linux.
    conns += connect(this, &Controller::putBlock, this, &Controller::on_putBlock);
    conns += connect(this, &Controller::putRpaIndex, this, &Controller::on_putRpaIndex);
    conns += connect(this, &Controller::putPhaseABlock, this, &Controller::on_putPhaseABlock);

    stopFlag = false;

    storage = std::make_shared<Storage>(options);

    conns += connect(storage.get(), &Storage::dbSuccessfullyOpened, this, &Controller::dbSuccessfullyOpened, Qt::DirectConnection);

    storage->startup(); // may throw here

    // Fast-sync crash recovery. If a prior fast-sync attempt crashed between the
    // FAST_SYNC_IN_PROGRESS stamp (launchFastC3Builder) and its clear (commitFastSyncReady),
    // the marker is still set. Policy:
    //   - Progressive mode: auto-wipe partial state and retry once. A second crash with the
    //     same marker is a fatal operator-facing error (avoids infinite wipe loop).
    //   - Strict mode: wipe unconditionally (the DB is in a known-bad state from a prior
    //     progressive crash) but don't count it as a fast-sync retry — strict never SETS
    //     the marker, so no loop risk.
    // Retry counter lives in a sidecar file outside the wipe radius.
    if (storage->isFastSyncInProgress()) {
        const bool progressiveMode =
            options->progressiveBootMode == Options::ProgressiveBootMode::Progressive;

        // Resume detection runs AHEAD of the existing crash-wipe path. If a
        // valid resumable manifest + sidecar exists (and the operator hasn't
        // forced a wipe), skip the wipe entirely and let the rest of startup
        // proceed with `fastSyncResumeContext` populated. The Phase C entry
        // path consults that context to skip dumptxoutset and resume the
        // builder from the manifest's `last_completed_height + 1`.
        //
        // `tryLoadFastSyncResumeContext` may throw `InternalError` on an
        // unknown sidecar schema — that's the downgrade-safety refusal,
        // intentionally allowed to propagate.
        const bool resumeViable = progressiveMode && tryLoadFastSyncResumeContext();
        if (resumeViable) {
            Log() << "[crash-recovery] RESUME path active — skipping crash-wipe; "
                     "[C-HistoryIndexBuild] will pick up at height "
                  << (fastSyncResumeContext->lastCompletedHeight + 1u);
        } else if (progressiveMode) {
            const int retryCount = readFastSyncRetryCount();
            if (retryCount >= 1) {
                Error() << "[crash-recovery] FAST_SYNC_IN_PROGRESS marker is still set after "
                        << retryCount << " auto-wipe retry attempt(s). The DB is in a half-"
                        << "synced state that cannot be safely resumed.\n"
                        << "  Next steps:\n"
                        << "    1. Inspect the log above for the fast-sync failure's root cause.\n"
                        << "    2. Wipe the datadir manually: `rm -rf " << options->datadir << "`\n"
                        << "       (including the retry sidecar: "
                        << fastSyncRetrySidecarPath() << ").\n"
                        << "    3. Fix the underlying issue (bitcoind v25+ with dumptxoutset, "
                        << "`fastsync_dump_dir` writable, etc.) OR\n"
                        << "       set `progressive_boot_mode = strict` in your config for a "
                        << "fully dependency-free block-by-block resync.\n"
                        << "  Exiting.";
                throw InternalError(QStringLiteral("fast-sync crash recovery exhausted after "
                                                   "%1 retry attempt(s); see log for details")
                                    .arg(retryCount));
            }
            Warning() << "[crash-recovery] FAST_SYNC_IN_PROGRESS marker set from a prior "
                      << "incomplete fast-sync attempt. Auto-wiping partial state and retrying "
                      << "(attempt 1 of 1).";
        } else {
            Warning() << "[crash-recovery] FAST_SYNC_IN_PROGRESS marker set from a prior "
                      << "progressive-mode crash; wiping partial state for a clean strict-mode "
                      << "boot. This is not counted as a fast-sync retry.";
        }
        if (!resumeViable) {
            if (!performFastSyncCrashWipe()) {
                Error() << "[crash-recovery] wipe failed — could not clean partial fast-sync state. "
                        << "Wipe the datadir manually (`rm -rf " << options->datadir
                        << "`) and restart.";
                throw InternalError(QStringLiteral("fast-sync crash recovery wipe failed"));
            }
            if (progressiveMode) {
                // Persist the retry counter BEFORE re-opening storage, so a crash during the
                // re-open is still counted and the next boot correctly sees retry >= 1.
                if (!writeFastSyncRetryCount(readFastSyncRetryCount() + 1)) {
                    Error() << "[crash-recovery] could not persist retry sidecar — refusing to "
                            << "retry without a durable counter (would risk an infinite wipe loop "
                            << "on repeated crashes). Wipe the datadir manually and restart.";
                    throw InternalError(QStringLiteral("could not persist fast-sync retry sidecar"));
                }
            } else {
                // Strict mode: clear any stale progressive-mode counter.
                clearFastSyncRetryCount();
            }
            Log() << "[crash-recovery] wipe complete; re-opening storage on clean datadir...";
            storage = std::make_shared<Storage>(options);
            conns += connect(storage.get(), &Storage::dbSuccessfullyOpened, this,
                             &Controller::dbSuccessfullyOpened, Qt::DirectConnection);
            storage->startup(); // may throw
            Log() << "[crash-recovery] storage re-opened clean; proceeding with fresh "
                  << (progressiveMode ? "progressive" : "strict")
                  << " boot (Phase A will re-capture from zero).";
        }
        // resumeViable: storage stays open, fastSyncResumeContext is populated,
        // PHASE_A_READY/PHASE_B_READY in meta CF route normal startup directly
        // to runPhaseCFastPipeline which inspects fastSyncResumeContext below.
    }

    loadPhaseAManifestFromDisk();
    if (!initPhaseASegmentCapture()) {
        Warning() << "Phase A segment capture is disabled due to initialization/recovery errors";
    }
    const auto startupTip = storage->latestTip().first;
    const bool phaseAReady = storage->isPhaseAReady();

    // Crash-safe resume: rebuild contiguous checkpoint from durable Phase A segment artifacts.
    if (!phaseAReady && options->progressiveBootMode == Options::ProgressiveBootMode::Progressive) {
        if (const auto recoveredCp = recoverPhaseACheckpointFromSegments(); recoveredCp.has_value()) {
            const auto priorCp = phaseAManifestCheckpointHeight();
            if (!priorCp.has_value() || *priorCp != *recoveredCp) {
                Log() << "Phase A checkpoint reconciled from segment replay: "
                      << (priorCp.has_value() ? QString::number(*priorCp) : QStringLiteral("<none>"))
                      << " -> " << *recoveredCp;
            }
            persistPhaseAManifest(kPhaseManifestStateRunning, *recoveredCp, false, true);
        }
    }

    const auto startupCp = phaseAManifestCheckpointHeight();
    std::optional<unsigned> startupCheckpoint;
    QString startupState = kPhaseManifestStateBootstrap;
    if (phaseAReady) {
        startupState = kPhaseManifestStateReady;
        // On RESUME, `storage->latestTip()` reflects HistoryIndexBuild's
        // PARTIAL progress (e.g. h=54545 when killed mid-run) — NOT Phase A's
        // actual capture endpoint (which was h=301588 in that example). The
        // existing logic blindly used `startupTip` as the Phase A checkpoint,
        // overwriting the correct manifest value with HistoryIndexBuild's
        // partial tip. That made the [C-SnapshotAcquisition] gap-fill think
        // Phase A only covered [0, 54545], compute a 246k-block "gap" up to
        // the snapshot base, and dispatch a doomed RPC chain that
        // ultimately corrupted the DB.
        //
        // Fix: when resume context is active, preserve the existing manifest
        // checkpoint (which is Phase A's true endpoint from the prior run)
        // rather than clobbering it with the post-resume storage tip.
        if (fastSyncResumeContext.has_value() && startupCp.has_value()) {
            startupCheckpoint = startupCp;
        } else if (startupTip >= 0) {
            startupCheckpoint = unsigned(startupTip);
        }
    } else {
        if (startupCp.has_value())
            startupCheckpoint = startupCp;
        else if (startupTip >= 0)
            startupCheckpoint = unsigned(startupTip);
        if (startupCheckpoint.has_value() && (startupTip < 0 || *startupCheckpoint > unsigned(startupTip)))
            startupState = kPhaseManifestStateRunning;
    }
    persistPhaseAManifest(startupState, startupCheckpoint, phaseAReady, true);

    bool phaseBReady = storage->isPhaseBReady();
    bool phaseCReady = storage->isPhaseCReady();
    if (options->progressiveBootMode == Options::ProgressiveBootMode::Progressive) {
        if (phaseAReady && !phaseBReady) {
            runPhaseBProgressivePipeline(QStringLiteral("startup"), false);
            phaseBReady = storage->isPhaseBReady();
            phaseCReady = storage->isPhaseCReady();
        } else if (phaseBReady) {
            const auto tip = storage->latestTip().first;
            persistPhaseBManifest(kPhaseManifestStateBReady,
                                  tip >= 0 ? std::make_optional<unsigned>(unsigned(tip)) : std::nullopt,
                                  true, std::nullopt, std::nullopt,
                                  std::nullopt, std::nullopt, std::nullopt, std::nullopt,
                                  std::nullopt, std::nullopt, true);
        }
        if (!phaseBReady && phaseCReady) {
            storage->setPhaseCReady(false);
            phaseCProgress = {};
            persistPhaseCManifest(kPhaseManifestStateCBootstrap, std::nullopt, false, true);
            phaseCReady = false;
        }
        if (phaseBReady && !phaseCReady) {
            // Progressive mode: snapshot fast-sync is the only Phase C dispatch at startup. If
            // it can't start, surface an operator-facing error. Mid-flight fallbacks inside the
            // fast-sync pipeline still call runPhaseCProgressivePipeline as a safety net.
            //
            // Two reasons to defer rather than call inline:
            //   1. `bitcoindmgr` is constructed later in this same `startup()` call. Calling
            //      `runPhaseCFastPipelineWithPath` inline sees `bitcoindmgr == nullptr` and
            //      bails with "no BitcoinDMgr available".
            //   2. Even after `bitcoindmgr` is constructed, its TCP connections to bitcoind
            //      come up async — the first `gotFirstGoodConnection` signal arrives ~tens
            //      of ms later. Calling Phase C before that signal causes "Unable to find
            //      a good BitcoinD connection" transport failures on the snapshot pre-check
            //      `getblockheader`.
            //
            // We hook into `gotFirstGoodConnection` from the not-yet-constructed bitcoindmgr
            // via a deferred lambda: by the time the lambda runs, `bitcoindmgr` exists and
            // we can connect a single-shot signal-slot pair to it. Use Qt::SingleShotConnection
            // so the connection auto-disconnects after the first fire. This works for both
            // the fresh-boot-with-PHASE_B_READY-already-set case (rare) and the resume case
            // (the common reason to hit this branch).
            QTimer::singleShot(0, this, [this]() {
                if (!bitcoindmgr) {
                    Error() << "[C] startup Phase C dispatch deferred but bitcoindmgr is still "
                               "null after the next event-loop tick — internal sequencing bug.";
                    return;
                }
                auto launch = [this]() {
                    if (!runPhaseCFastPipeline(QStringLiteral("startup"))) {
                        Error() << "[C] snapshot fast-sync could not start at startup. Check "
                                   "config (bitcoind v25+ with `dumptxoutset`, `fastsync_dump_dir` "
                                   "mounted RW in both containers). Set `progressive_boot_mode = "
                                   "strict` to fall back to block-by-block indexing.";
                    }
                };
                // If a connection is ALREADY good (race window between deferred fire and the
                // signal-slot wiring) launch immediately; otherwise wait for the first
                // good-connection signal. Either way we run exactly once.
                connect(bitcoindmgr.get(), &BitcoinDMgr::gotFirstGoodConnection, this,
                        [launch](quint64) { launch(); }, Qt::SingleShotConnection);
            });
        }
        else if (phaseCReady) {
            const auto m = phaseCManifestSnapshot();
            bool okInput = false, okCp = false, okSeq = false, okEpoch = false, okChecks = false, okFailures = false;
            const auto input = m.value("c_input_height").toULongLong(&okInput);
            const auto cp = m.value("c_checkpoint_height").toULongLong(&okCp);
            const auto seq = m.value("c_commit_seq").toULongLong(&okSeq);
            const auto epoch = m.value("c_reorg_epoch").toULongLong(&okEpoch);
            const auto checks = m.value("c_invariant_checks").toULongLong(&okChecks);
            const auto failures = m.value("c_invariant_failures").toULongLong(&okFailures);
            phaseCProgress.active = true;
            phaseCProgress.inputHeight = okInput ? unsigned(std::min<qulonglong>(input, std::numeric_limits<unsigned>::max())) : 0u;
            phaseCProgress.checkpointHeight = okCp ? unsigned(std::min<qulonglong>(cp, std::numeric_limits<unsigned>::max())) : 0u;
            phaseCProgress.commitSeq = okSeq ? seq : 0u;
            phaseCProgress.reorgEpoch = okEpoch ? epoch : 0u;
            phaseCProgress.invariantChecks = okChecks ? checks : 0u;
            phaseCProgress.invariantFailures = okFailures ? failures : 0u;
            phaseCProgress.invariantSampleHashXs.clear();
            phaseCProgress.blocksSinceCheckpoint = 0u;
            const auto tip = storage->latestTip().first;
            persistPhaseCManifest(kPhaseManifestStateCReady,
                                  tip >= 0 ? std::make_optional<unsigned>(unsigned(tip)) : phaseCManifestCheckpointHeight(),
                                  true, true);
        }
    }

    Log() << "Progressive boot mode: " << options->progressiveBootModeString()
          << ", PHASE_A_READY=" << storage->isPhaseAReady()
          << ", PHASE_B_READY=" << storage->isPhaseBReady()
          << ", PHASE_C_READY=" << storage->isPhaseCReady();

    // check that the coin from DB is known and supported
    {
        const auto coin = storage->getCoin();
        const auto ctype = BTC::coinFromName(coin);
        if (!storage->isNewlyInitialized() && ctype == BTC::Coin::Unknown) {
            if (!coin.isEmpty()) {
                // Coin field in DB is unrecognized. Complain.
                throw InternalError(QString("This database was synched to a bitcoind for the coin \"%1\", yet that coin"
                                            " is unknown to this version of %2. Please use the version of %2 that was"
                                            " used to create this database, or specify a different datadir to create"
                                            " a new database.").arg(coin, QString{APPNAME}));
            } else {
                // this should never happen for not-newly-initialized DBs. Indicates programming error in codebase.
                throw InternalError("Database \"Coin\" field is empty yet the database has data! This should never happen. FIXME!!");
            }
        }
        // set the atomic -- this affects how we parse blocks, etc
        coinType.store(ctype, std::memory_order_relaxed);
        if (ctype != BTC::Coin::Unknown) {
            bitcoin::SetCurrencyUnit(coin.toStdString());
            didReceiveCoinDetectionFromBitcoinDMgr.store(true, std::memory_order_relaxed); // latch this to true now so we don't stall waiting for bitcoind to tell us our "Coin" before we do synching, because we know our coin already!
        }
    }


    if (!options->dumpScriptHashes.isEmpty()) {
        // `--dump-sh` iterates the shist CF; in progressive mode that CF is only fully
        // populated AFTER PHASE_C_READY. Running the dump pre-Phase-C would emit a partial
        // or empty file. Defer until the first upToDate signal — by commit "abandon early
        // serving", upToDate only fires at PHASE_C_READY in progressive mode, so this
        // guarantees a fully-indexed dump.
        if (storage->isPhaseCReady()) {
            // Already indexed (e.g., re-launch on an up-to-date DB). Dump synchronously.
            dumpScriptHashes(options->dumpScriptHashes);
        } else {
            Log() << "Dump: deferring --dump-sh output to \"" << options->dumpScriptHashes
                  << "\" until PHASE_C_READY — scripthash index is incomplete during "
                  << "progressive Phase A/B/C build-out.";
            auto connPtrDump = std::make_shared<QMetaObject::Connection>();
            *connPtrDump = connect(this, &Controller::upToDate, this, [this, connPtrDump] {
                if (connPtrDump) disconnect(*connPtrDump);
                if (!options->dumpScriptHashes.isEmpty())
                    dumpScriptHashes(options->dumpScriptHashes);
            }, Qt::QueuedConnection);
        }
    }

    bitcoindmgr = std::make_shared<BitcoinDMgr>(options->bdNClients, options->bdRPCInfo);
    {
        auto constexpr waitTimer = "wait4bitcoind", callProcessTimer = "callProcess";
        int constexpr msgPeriod = 10000, // 10sec
                      smallDelay = 100;

        // some setup code that waits for bitcoind to be ready before kicking off our "process" method
        auto waitForBitcoinD = [this] {
            lostConn = true;
            stopTimer(pollTimerName);
            stopTimer(callProcessTimer);
            callOnTimerSoon(msgPeriod, waitTimer, []{ Log("Waiting for bitcoind..."); return true; }, false, Qt::TimerType::VeryCoarseTimer);
        };
        waitForBitcoinD();
        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::coinDetected, this, &Controller::on_coinDetected,
                         /* NOTE --> */ Qt::DirectConnection);
        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::allConnectionsLost, this, waitForBitcoinD);
        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::allConnectionsLost, this, [this]{ zmqStopAll(); });
        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::gotFirstGoodConnection, this, [this](quint64 id) {
            // connection to kick off our 'process' method once the first auth is received
            if (lostConn) {
                lostConn = false;
                stopTimer(waitTimer);
                DebugM("Auth recvd from bicoind with id: ", id, ", proceeding with processing ...");
                callOnTimerSoonNoRepeat(smallDelay, callProcessTimer, [this]{process();}, true);

                // also (re)start the zmq notifier(s) if we had any before and bitcoind came back (but only if we are
                // "ready" and able to serve connections)
                if (srvmgr)
                    zmqStartAllKnown();
            }
        });

        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::zmqNotificationsChanged, this, [this](BitcoinDZmqNotifications bdzmqs) {
            // NB: this only fires if ZmqSubNotifier::isAvailable() == true
            using enum ZmqTopic::Tag;
            for (const auto topic : zmqs.allTopics) {
                if (const auto & topicAddr = bdzmqs.value(topic.str());
                        !topicAddr.isEmpty() && /* if hashtx allowed: */ (topic.tag != HashTx || options->zmqAllowHashTx)) {
                    auto & state = zmqs[topic];
                    state.lastKnownAddr = topicAddr;
                    DebugM("\"", topic.str(), "\" topic address: ", state.lastKnownAddr);
                    // We only start the ZMQ notifier once we are "ready" and the servers are started
                    // (see also one of the upToDate triggered slots below)
                    if (srvmgr) {
                        // maybe restart if it was running (to apply new address)
                        if (state.notifier && state.notifier->isRunning()) {
                            DebugM("applying new ", topic.str(), " address to already-running zmq notifier");
                        }
                        zmqTopicStart(topic); // may re-start existing notifier, or create a new one if none exists
                    }
                } else {
                    // bitcoind lacks this topicName endpoint (e.g. lacks "hashblock" or "hashtx") -- stop existing
                    // notifier, if it exists
                    zmqTopicStop(topic);
                    if (auto *state = zmqs.find(topic))
                        state->lastKnownAddr.clear(); // mark that the "last known" address is empty so we don't attempt to re-connect to it.
                }
            }
        });

        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::inWarmUp, this, [last = -1.0](const QString &msg) mutable {
            // just print a message to the log as to why we keep dropping conn. -- if bitcoind is still warming up
            auto now = Util::getTimeSecs();
            if (now-last >= 1.0) { // throttled to not spam log
                last = now;
                Log() << "bitcoind is still warming up: " << msg;
            }
        });

        // notify the bitcoind mgr when we enter/exit block download phase so that it treats connections differently
        conns += connect(this, &Controller::downloadingBlocks, bitcoindmgr.get(), &BitcoinDMgr::inBlockDownload);
    }

    bitcoindmgr->startup(); // may throw

    // We defer listening for connections until we hit the "upToDate" state at least once, to prevent problems
    // for clients. In addition, we refuse to bind the listen socket until PHASE_C_READY is set in progressive
    // mode — pre-Phase-C RPC / API is not supported. Strict mode is exempt because it never flips PHASE_C_READY
    // (its readiness is implicit in block-by-block replay).
    auto connPtr = std::make_shared<QMetaObject::Connection>();
    *connPtr = connect(this, &Controller::upToDate, this, [this, connPtr] {
        const bool readyToServe = storage
            && (options->progressiveBootMode == Options::ProgressiveBootMode::Strict
                || storage->isPhaseCReady());
        if (!readyToServe) {
            // Defensive: if any upstream caller fires upToDate before PHASE_C_READY, stay dormant.
            // The primary gate lives at process() tip-match; this is belt-and-braces.
            DebugM("upToDate received before PHASE_C_READY in progressive mode; deferring SrvMgr startup.");
            return;
        }
        // the below code runs precisely once after the first upToDate signal that passes the readyToServe gate
        if (connPtr) disconnect(*connPtr);
        if (!srvmgr) {
            if (!origThread) {
                Fatal() << "INTERNAL ERROR: Controller's creation thread is null; cannot start SrvMgr, exiting!";
                return;
            }

            masterNotifySubsFlag = true; // permanently latch this to true. notifications enabled.

            srvmgr = std::make_unique<SrvMgr>(options, sslCertMonitor, storage, bitcoindmgr);
            // this object will live on our creation thread (normally the main thread)
            srvmgr->moveToThread(origThread);
            // now, start it up on our creation thread (normally the main thread)
            Util::VoidFuncOnObjectNoThrow(srvmgr.get(), [this]{
                // creation thread (normally the main thread)
                try {
                    srvmgr->startup(); // may throw Exception, waits for servers to bind
                } catch (const Exception & e) {
                    // exit app on bind/listen failure.
                    Fatal() << e.what();
                }
            }); // wait for srvmgr's thread (usually the main thread)

            // connect the header subscribe signal
            conns += connect(this, &Controller::newHeader, srvmgr.get(), &SrvMgr::newHeader);

            // If BitcoinDMgr told us about a ZMQ notification address for a topic we care about, start the ZMQ notifier
            // (this does not happen if no ZMQ enabled at compile-time)
            zmqStartAllKnown();
        }
    }, Qt::QueuedConnection);

    // Checks if the remote bitcoind has -txindex or can serve arbitrary transactions. Called initially when upToDate()
    // is first emitted, and disconnects itself from upToDate if we did in fact detect that bitcoind can serve arbitrary
    // tx's. If there is an error retrieving tx #1, it will warn the user to enable txindex.
    // Assumption: tx #1 is not a bitcoind wallet tx. (If it is, then we will get a possible false positive here).
    auto connPtr2 = std::make_shared<QMetaObject::Connection>();
    *connPtr2 = connect(this, &Controller::upToDate, this, [this, connPtr2] {
        if (options->progressiveBootMode == Options::ProgressiveBootMode::Progressive) {
            // Progressive mode intentionally defers strict txnum2txhash assumptions during
            // startup (fast-sync Phase C pipeline builds them in [C-HistoryIndexBuild]).
            disconnect(*connPtr2);
            Log() << "Progressive mode: deferring strict txindex verification probe during startup.";
            return;
        }
        if (storage->getTxNum() <= 1)
            return; // no tx #1 yet; retry on a future upToDate pulse
        const auto optHash = storage->hashForTxNum(1, false, nullptr, true); // skip cache, read from txNum2txHash file to get first non-genesis tx hash
        if (!optHash) return; // no blocks yet, somehow. must be a brand new chain. we will be called again later when blocks start showing up.
        auto onSuccess = [this, connPtr2, hash=*optHash] (const RPC::Message &resp) {
            bitcoin::CMutableTransaction tx;
            constexpr auto kErrLine2 = "Something is wrong with either BitcoinD or our ability to understand its RPC responses.";
            try {
                BTC::Deserialize(tx, Util::ParseHexFast(resp.result().toByteArray()), 0, isSegWitCoin(), isMimbleWimbleCoin(), isBCHCoin());
            } catch (const std::exception &e) {
                Error() << "Failed to deserialize tx #1 with txid " << hash.toHex() << ": " << e.what();
                Error() << kErrLine2;
                return;
            }
            if (BTC::Hash2ByteArrayRev(tx.GetHash()) != hash) {
                Error() << "Failed to validate tx #1 with txid " << hash.toHex();
                Error() << kErrLine2;
                return;
            }
            DebugM("BitcoinD verified to have txindex enabled");
            // success! disconnect the slot now, connPtr2 will delete the managed object when we return.
            disconnect(*connPtr2);
        };
        auto onError = [] (const RPC::Message &resp) {
            Error() << "\n"
                    << "******************************************************************************\n"
                    << "*   Error: txindex verification failed!                                      *\n"
                    << "*   Please ensure that your BitcoinD node has txindex enabled (-txindex=1)   *\n"
                    << "******************************************************************************\n\n"
                    << "Error response was:\n\n\t" << resp.errorMessage() << "\n\n";
        };
        auto onFail = [] (RPC::Message::Id, const QString &errMsg) {
            Warning() << "Unable to verify that BitcoinD is using txindex. Error: " << errMsg;
        };
        // ask bitcoind for tx #1 (first tx after genesis) to ensure it has txindex enabled.
        bitcoindmgr->submitRequest(this, IdMixin::newId(), "getrawtransaction", {Util::ToHexFast(*optHash), false}, onSuccess, onError, onFail);
    }, Qt::QueuedConnection);

    {
        // logging/stats timers stuff
        constexpr const char * mempoolLogTimer = "mempoolLogTimer";
        constexpr int mempoolLogTimerTimeout = 10000; // 10 secs (the actual printing happens once every 30 seconds if changed)
        // set up the mempool status log timer
        conns += connect(this, &Controller::upToDate, this, [this]{
            callOnTimerSoon(mempoolLogTimerTimeout, mempoolLogTimer, [this]{
                printMempoolStatusToLog();
                return true;
            }, false, Qt::TimerType::VeryCoarseTimer);
        });
        conns += connect(this, &Controller::synchronizing, this, [this]{ stopTimer(mempoolLogTimer);});
        conns += connect(bitcoindmgr.get(), &BitcoinDMgr::allConnectionsLost, this, [this]{ stopTimer(mempoolLogTimer);});
    }

    {
        // set up periodic refresh of mempool fee histogram
        constexpr const char *feeHistogramTimer = "feeHistogramTimer";
        constexpr int feeHistogramTimerInterval = 10 * 1000; // every 10 seconds
        conns += connect(this, &Controller::upToDate, this, [this] {
            callOnTimerSoon(feeHistogramTimerInterval, feeHistogramTimer, [this]{
                storage->refreshMempoolHistogram();
                return true;
            }, false, Qt::TimerType::CoarseTimer);
        });
        conns += connect(this, &Controller::synchedMempool, this, [this]{
            // If we just synched the mempool after a new block arrived, or for the first time after app start,
            // refresh the fee histogram immediately.
            if (needFeeHistogramUpdate) {
                needFeeHistogramUpdate = false;
                storage->refreshMempoolHistogram();
                restartTimer(feeHistogramTimer);
            }
        });
        // disable the timer if downloading blocks and restart it later when up-to-date
        conns += connect(this, &Controller::synchronizing, this, [this]{
            stopTimer(feeHistogramTimer);
            needFeeHistogramUpdate = true; // indicate that the next time synchedMempool() is emitted, do a fee histogram refresh
        });
    }

    {
        // Small utility function to add "ignore" txhashes coming from SynchMempoolTask to our somewhat-persistent
        // mempoolIgnoreTxns set (this set is cleared each time the tip changes, but persists across mempool synchs
        // for a given tip).
        conns += connect(this, &Controller::ignoreMempoolTxn, this, [this] (const QByteArray & txHash) {
            if (mempoolIgnoreTxns.insert(txHash).second)
                DebugM("Added txHash: ", txHash.toHex(), " to mempool ignore set, set size now: ", mempoolIgnoreTxns.size());
        });
        // Another small utility function: clears the mempoolIgnoreTxns set whenever we see a new tip
        conns += connect(this, &Controller::newHeader, this, [this] {
            // we just got to a new tip, clear this (will be repopulated in SynchMempoolTask if need be)
            if (!mempoolIgnoreTxns.empty()) DebugM("mempoolIgnoreTxns: ", mempoolIgnoreTxns.size(), Util::Pluralize(" txHash", mempoolIgnoreTxns.size()), " cleared");
            mempoolIgnoreTxns.clear();
        });
    }

    start();  // start our thread
}

void Controller::on_coinDetected(const BTC::Coin detectedtype)
{
    // NOTE: This runs in the bitcoindmgr thread, and not in our thread. Any operations here should bear that in mind
    // and not touch any local class variables that are not guarded by a lock and/or are not atomic.
    didReceiveCoinDetectionFromBitcoinDMgr.store(true, std::memory_order_relaxed);
    const auto ourtype = coinType.load(std::memory_order_relaxed);
    if (ourtype == BTC::Coin::Unknown) {
        // We had no coin set in DB, but we just detected the coin, set it now and return.
        // This is the common case with no misconfiguration.
        coinType = detectedtype;
        const auto coinName = BTC::coinToName(detectedtype);
        storage->setCoin(coinName); // thread-safe call to storage, ok to do here.
        bitcoin::SetCurrencyUnit(coinName.toStdString());
        return;
    }
    if (ourtype != detectedtype) {
        // Misconfiguration -- DB says one thing and bitcoind says another. Complain and exit.
        if (detectedtype == BTC::Coin::BTC && ourtype == BTC::Coin::BCH) {
            // bitcoind is Core, yet we are expecting BCH
            Fatal() << "\n\n"

                       "You are connected to a Bitcoin Core (BTC) bitcoind, yet this database was not\n"
                       "synched to a BTC chain.\n\n"

                       "Please either connect to the appropriate bitcoind for this database, or delete\n"
                       "the datadir and resynch to this bitcoind.\n";
        } else if (detectedtype == BTC::Coin::BCH && ourtype == BTC::Coin::BTC){
            // bitcoind is not Core, we are expecting BTC
            Fatal() << "\n\n"
                       "You are connected to a non-Bitcoin Core (BTC) bitcoind, yet this database was\n"
                       "synched to a BTC chain.\n\n"

                       "At the present time, to use BTC, bitcoind must be Bitcoin Core v0.17.0 or above.\n"
                       "Please either connect to the appropriate bitcoind for this database, or delete\n"
                       "the datadir and resynch.\n";
        } else {
            // Generic message for LTC/BCH/BTC mismatch.
            Fatal() << "Unexpected coin combination: ourtype=" << BTC::coinToName(ourtype)
                    << ", rpc daemon's type=" <<  BTC::coinToName(detectedtype) << ". Are you connected to the"
                    << " right node for this " << APPNAME << " database?";
        }
    }
}

void Controller::cleanup()
{
    stopFlag = true;
    phaseAAdaptiveExtraThrottleMsec.store(0u, std::memory_order_relaxed);
    phaseAAdaptiveBacklogCap.store(0u, std::memory_order_relaxed);
    resetPhaseAFastCapture();
    if (!flushPhaseASegmentCaptureFile())
        Warning() << "Phase A segment flush failed during cleanup";
    phaseASegmentCapture.activeFile.reset();
    stop();
    tasks.clear(); // deletes all tasks asap
    zmqStopAll(true); // Stop ZMQ notifiers
    if (srvmgr) { Log("Stopping SrvMgr ... "); srvmgr->cleanup(); srvmgr.reset(); }
    if (bitcoindmgr) { Log("Stopping BitcoinDMgr ... "); bitcoindmgr->cleanup(); bitcoindmgr.reset(); }
    if (storage) { Log("Closing storage ..."); storage->cleanup(); storage.reset(); }
    sm.reset();
}

/// Encapsulates basically the data returned from bitcoind by the getblockchaininfo RPC method.
/// This has been separated out into its own struct for future use to detect blockchain changes.
struct ChainInfo {
    QString toString() const;

    QString chain = "";
    int blocks = 0, headers = -1;
    QByteArray bestBlockhash; ///< decoded bytes
    double difficulty = 0.0;
    int64_t mtp = 0;
    double verificationProgress = 0.0;
    bool initialBlockDownload = false;
    QByteArray chainWork; ///< decoded bytes
    size_t sizeOnDisk = 0;
    bool pruned = false;
    QString warnings;
};

struct GetChainInfoTask final : public CtlTask
{
    GetChainInfoTask(Controller *ctl_) : CtlTask(ctl_, "Task.GetChainInfo") {}
    ~GetChainInfoTask() override { stop(); } // paranoia
    void process() override;

    ChainInfo info;
};

void GetChainInfoTask::process()
{
    submitRequest("getblockchaininfo", QVariantList{}, [this](const RPC::Message & resp){
        const auto Err = [this, id=resp.id.toInt()](const QString &thing) {
            const auto msg = QString("Failed to parse %1").arg(thing);
            errorCode = id;
            errorMessage = msg;
            throw Exception(msg);
        };
        try {
            bool ok = false;
            const auto map = resp.result().toMap();

            if (map.isEmpty()) Err("response; expected map");

            info.blocks = map.value("blocks").toInt(&ok);
            if (!ok || info.blocks < 0) Err("blocks"); // enforce positive blocks number

            info.chain = map.value("chain").toString();
            if (info.chain.isEmpty()) Err("chain");

            info.headers = map.value("headers").toInt(); // error ignored here
            if (info.headers < info.blocks) {
                // This may happen if for some reason bitcoind omits this info or there is a parse error.
                // We rely on this field being >= info.blocks in later code so just enforce that invariant now.
                info.headers = info.blocks;
                DebugM("bitcoind did not return the expected headers field, expected headers >= blocks (headers=",
                       map.value("headers").toString(), ", blocks=", info.blocks, ")");
            }

            info.bestBlockhash = Util::ParseHexFast(map.value("bestblockhash").toByteArray());
            if (info.bestBlockhash.size() != HashLen) Err("bestblockhash");

            info.difficulty = map.value("difficulty").toDouble(); // error ignored here
            info.mtp = map.value("mediantime").toLongLong(); // error ok
            info.verificationProgress = map.value("verificationprogress").toDouble(); // error ok

            if (auto v = map.value("initialblockdownload"); v.canConvert<bool>())
                info.initialBlockDownload = v.toBool();
            else {
                //Err("initialblockdownload");
                // tolerate missing initialblockdownload key since bchd doesn't emit this key
                info.initialBlockDownload = false;
            }

            info.chainWork = Util::ParseHexFast(map.value("chainwork").toByteArray()); // error ok
            info.sizeOnDisk = map.value("size_on_disk").toULongLong(); // error ok
            info.pruned = map.value("pruned").toBool(); // error ok
            info.warnings = map.value("warnings").toString(); // error ok

            TraceM(info.toString());

            emit success();
        } catch (const Exception & e) {
            Error() << "INTERNAL ERROR: " << e.what();
            emit errored();
        }
    });
}

QString ChainInfo::toString() const
{
    QString ret;
    {
        QTextStream ts(&ret, QIODevice::WriteOnly|QIODevice::Truncate);
        ts << "(ChainInfo"
           << " chain: \"" << chain << "\""
           << " blocks: " << blocks
           << " headers: " << headers
           << " bestBlockHash: " << bestBlockhash.toHex()
           << " difficulty: " << QString::number(difficulty, 'f', 9)
           << " mtp: " << mtp
           << " verificationProgress: " << QString::number(verificationProgress, 'f', 6)
           << " ibd: " << initialBlockDownload
           << " chainWork: " << chainWork.toHex()
           << " sizeOnDisk: " << sizeOnDisk
           << " pruned: " << pruned
           << " warnings: \"" << warnings << "\""
           << ")";
    }
    return ret;
}

using VarDLTaskResult = std::variant<PreProcessedBlockPtr, Controller::PhaseABlockDataPtr, Controller::RpaOnlyModeDataPtr>;

struct DownloadBlocksTask : CtlTask
{
    DownloadBlocksTask(unsigned from, unsigned to, unsigned stride, unsigned numBitcoinDClients,
                       int rpaStartHeight/* <0 means disabled*/, bool phaseAFetchRawMode, Controller *ctl);
    ~DownloadBlocksTask() override { stop(); } // paranoia
    void process() override final;

    const unsigned from = 0, to = 0, stride = 1, expectedCt = 1;
    unsigned next = 0;
    std::atomic_uint goodCt = 0;
    bool maybeDone = false;
    const bool TRACE = Trace::isEnabled();

    int q_ct = 0;
    const int max_q; // todo: tune this, for now it is numBitcoinDClients + 1

    static constexpr int HEADER_SIZE = BTC::GetBlockHeaderSize();

    std::atomic<size_t> nTx = 0, nIns = 0, nOuts = 0;

    const bool allowSegWit; ///< initted in c'tor. If true, deserialize blocks using the optional segwit extensons to the tx format.
    const bool allowMimble; ///< like above, but if true we allow mimblewimble (litecoin)
    const bool allowCashTokens; ///< allow special cashtoken deserialization rules (BCH only)
    const int rpaStartHeight; ///< if >= 0, rpa data will be indexed in PreProcessedBlock, starting at this height.
    const bool phaseAFetchRawMode; ///< if true, downloader emits raw blocks into Controller's bounded Phase A pipeline.
    std::optional<CoTask> rpaTask; ///< this gets created only at the point where current block height >= rpaStartHeight && rpaStartHeight > -1

    void do_get(unsigned height);

    // basically computes expectedCt. Use expectedCt member to get the actual expected ct. this is used only by c'tor as a utility function
    static size_t nToDL(unsigned from, unsigned to, unsigned stride)  { return size_t( (((to-from)+1) + stride-1) / qMax(stride, 1U) ); }
    // thread safe, this is a rough estimate and not 100% accurate
    size_t nSoFar(double prog=-1) const { if (prog<0.) prog = lastProgress; return size_t(qRound(expectedCt * prog)); }
    // given a position in the headers array, return the height
    size_t index2Height(size_t index) { return size_t( from + (index * stride) ); }
    // given a block height, return the index into our array
    size_t height2Index(size_t h) { return size_t( ((h-from) + stride-1) / stride ); }
protected:
    virtual VarDLTaskResult process_block_guts(unsigned bnum, const BlockHash &bhash, const QByteArray &rawblock, const bitcoin::CBlock &cblock);
};

DownloadBlocksTask::DownloadBlocksTask(unsigned from, unsigned to, unsigned stride, unsigned nClients, int rpaHeight,
                                       const bool phaseAFetchRawMode_, Controller *ctl_)
    : CtlTask(ctl_, QStringLiteral("Task.DL %1 -> %2").arg(from).arg(to)), from(from), to(to), stride(stride),
      expectedCt(unsigned(nToDL(from, to, stride))), max_q(int(nClients)+1),
      allowSegWit(ctl_->isSegWitCoin()), allowMimble(ctl_->isMimbleWimbleCoin()), allowCashTokens(ctl_->isBCHCoin()),
      rpaStartHeight(rpaHeight), phaseAFetchRawMode(phaseAFetchRawMode_)
{
    FatalAssert(to >= from && ctl_ && stride > 0, "Invalid params to DonloadBlocksTask c'tor, FIXME!");
    if (stride > 1 || expectedCt > 1) {
        // tolerate slow request responses (up to 10 mins) if downloading multiple blocks
        // fixes issue #116
        reqTimeout = Options::bdTimeoutMax; // 10 mins
        DebugM(objectName(), ": multi-block download, will use very long RPC request timeout of ",
               QString::number(reqTimeout/1e3, 'f', 1), " sec");
    }
    next = from;
}

void DownloadBlocksTask::process()
{
    if (next > to) {
        if (maybeDone) {
            if (goodCt >= expectedCt)
                emit success();
            else {
                errorCode = int(expectedCt - goodCt);
                errorMessage = QString("missing %1 blocks").arg(errorCode);
                emit errored();
            }
        }
        return;
    }

    do_get(next);
    next += stride;
}

void DownloadBlocksTask::do_get(unsigned int bnum)
{
    if (ctl->isStopping())  return; // short-circuit early return if controller is stopping
    if (unsigned msec = ctl->downloadTaskRecommendedThrottleTimeMsec(bnum); msec > 0) {
        // Controller told us to back off because it is backlogged.
        // Schedule ourselves to run again soon and return.
        Util::AsyncOnObject(this, [this, bnum]{
            do_get(bnum);
        }, msec, Qt::TimerType::PreciseTimer);
        return;
    }
    submitRequest("getblockhash", {bnum}, [this, bnum](const RPC::Message & resp){
        QVariant var = resp.result();
        const auto hash = Util::ParseHexFast(var.toByteArray());
        if (hash.length() == HashLen) {
            submitRequest("getblock", {var, false}, [this, bnum, hash](const RPC::Message & resp){
                try {
                    auto rawblock = Util::ParseHexFast(resp.result().toByteArray());
                    const auto header = rawblock.left(HEADER_SIZE); // we need a deep copy of this anyway so might as well take it now.
                    QByteArray chkHash;
                    if (bool sizeOk = header.length() == HEADER_SIZE; sizeOk && (chkHash = BTC::HashRev(header)) == hash) {
                        PreProcessedBlockPtr maybe_ppb; // either this is filled
                        Controller::PhaseABlockDataPtr maybe_phaseABlock; // progressive Phase A raw-capture mode
                        Controller::RpaOnlyModeDataPtr maybe_rpaOnlyMode;  // or this is.. but not both!
                        if (phaseAFetchRawMode) {
                            maybe_phaseABlock = std::make_shared<Controller::PhaseABlockData>();
                            maybe_phaseABlock->height = bnum;
                            maybe_phaseABlock->hash = hash;
                            maybe_phaseABlock->rawBlockSizeBytes = size_t(rawblock.size());
                            maybe_phaseABlock->rawBlock = std::move(rawblock);
                        } else {
                            try {
                                const auto cblock = BTC::Deserialize<bitcoin::CBlock>(rawblock, 0, allowSegWit, allowMimble, allowCashTokens, allowMimble /* throw if junk at end if Litecoin (catch deser. bugs) */);
                                {
                                    VarDLTaskResult var = process_block_guts(bnum, hash, rawblock, cblock);
                                    std::visit(
                                        Overloaded{
                                            [&](PreProcessedBlockPtr & p) { maybe_ppb = std::move(p); },
                                            [&](Controller::PhaseABlockDataPtr & p) { maybe_phaseABlock = std::move(p); },
                                            [&](Controller::RpaOnlyModeDataPtr & r) { maybe_rpaOnlyMode = std::move(r); }
                                        }, var);
                                }
                                if (allowMimble && Debug::isEnabled()) {
                                    // Litecoin only
                                    bool doSerChk{};
                                    if (cblock.mw_blob) {
                                        const auto n = std::min(cblock.mw_blob->size(), size_t(60));
                                        TraceM("MimbleBlock: ", bnum, ", data_size: ", cblock.mw_blob->size(),
                                               ", first ", n, " bytes: ",
                                               Util::ToHexFast(QByteArray::fromRawData(reinterpret_cast<const char *>(cblock.mw_blob->data()), n)));
                                        doSerChk = true;
                                    }
                                    if (cblock.vtx.size() >= 2 && cblock.vtx.back()->mw_blob && cblock.vtx.back()->mw_blob->size() > 1) {
                                        const auto & tx = *cblock.vtx.back();
                                        const auto n = std::min(tx.mw_blob->size(), size_t(60));
                                        // We debug out in Green here to catch this very rare thing which I have never seen before
                                        // to see if it's possible. Someday can demote this to Trace.
                                        Debug(Log::Green) << "MimbleTxn in block: " << bnum << ", hash: " << QString::fromStdString(tx.GetId().ToString())
                                                          << ", data_size: " << tx.mw_blob->size() << ", first " << n << " bytes: "
                                                          << Util::ToHexFast(QByteArray::fromRawData(reinterpret_cast<const char *>(tx.mw_blob->data()), n));
                                        doSerChk = true;
                                    }
                                    // check sanity (debug builds only)
                                    if constexpr (!isReleaseBuild()) {
                                        if (doSerChk && rawblock != BTC::Serialize(cblock, allowSegWit, allowMimble)) {
                                            Fatal() << "Block re-serialized to different data! FIXME!";
                                            return;
                                        }
                                    }
                                } // /Litecoin only
                            } catch (const std::ios_base::failure &e) {
                                // deserialization error -- check if block is segwit and we are not segwit
                                if (!allowSegWit) {
                                    try {
                                        const auto cblock2 = BTC::DeserializeSegWit<bitcoin::CBlock>(rawblock);
                                        // If we get here the block deserialized ok as segwit but not ok as non-segwit.
                                        // We must assume that there is some misconfiguration e.g. the remote is BTC
                                        // but DB is not expecting BTC. This can happen if user is using non-Satoshi
                                        // bitcoind with BTC.  We only support /Satoshi... as uagent for BTC due to the
                                        // way that our auto-detection works.
                                        if (std::any_of(cblock2.vtx.begin(), cblock2.vtx.end(),
                                                        [](const auto &tx){ return tx->HasWitness(); }))
                                            throw InternalError("SegWit block encountered for non-SegWit coin."
                                                                " If you wish to use BTC, please delete the datadir and"
                                                                " resynch using Bitcoin Core v0.17.0 or later.");
                                    } catch (const std::ios_base::failure &) { /* ignore -- block is bad as segwit too. */}
                                }
                                throw; // outer catch clause will handle printing the message
                            }
                        }
                        assert(bool(maybe_ppb) + bool(maybe_phaseABlock) + bool(maybe_rpaOnlyMode) == 1);

                        // Grab some stats
                        const size_t numTxns = maybe_ppb ? maybe_ppb->txInfos.size()
                                                         : (maybe_phaseABlock ? 0u : maybe_rpaOnlyMode->nTx),
                                     numIns  = maybe_ppb ? maybe_ppb->inputs.size()
                                                         : (maybe_phaseABlock ? 0u : maybe_rpaOnlyMode->nIns),
                                     numOuts = maybe_ppb ? maybe_ppb->outputs.size()
                                                         : (maybe_phaseABlock ? 0u : maybe_rpaOnlyMode->nOuts);

                        if (TRACE) Trace() << "block " << bnum << " size: " << rawblock.size() << " nTx: " << numTxns;

                        if (!maybe_phaseABlock)
                            rawblock.clear(); // free memory right away (needed for ScaleNet huge blocks)

                        // . <--- NOTE: rawblock not to be used beyond this point (it is now empty)

                        // update some stats for /stats endpoint
                        nTx += numTxns;
                        nOuts += numOuts;
                        nIns += numIns;

                        const size_t index = height2Index(bnum);
                        ++goodCt;
                        q_ct = qMax(q_ct-1, 0);
                        lastProgress = double(index) / double(expectedCt);
                        if (!(bnum % 1000) && bnum) {
                            emit progress(lastProgress);
                        }
                        if (TRACE) Trace() << resp.method << ": header for height: " << bnum << " len: " << header.length();

                        // send the result off to the Controller
                        if (maybe_ppb) {
                            // send the block off to the Controller thread for further processing and for save to db
                            emit ctl->putBlock(this, maybe_ppb);
                        } else if (maybe_phaseABlock) {
                            emit ctl->putPhaseABlock(this, maybe_phaseABlock);
                        } else {
                            // RPA-only indexing mode, send the serialized RPA prefix table data to the Controller thread
                            emit ctl->putRpaIndex(this, maybe_rpaOnlyMode);
                        }

                        if (goodCt >= expectedCt) {
                            // flag state to maybeDone to do checks when process() called again
                            maybeDone = true;
                            AGAIN();
                            return;
                        }
                        while (goodCt + unsigned(q_ct) < expectedCt && q_ct < max_q) {
                            // queue multiple at once
                            AGAIN();
                            ++q_ct;
                        }
                    } else if (!sizeOk) {
                        Warning() << resp.method << ": at height " << bnum << " header not valid (decoded size: " << header.length() << ")";
                        errorCode = int(bnum);
                        errorMessage = QString("bad size for height %1").arg(bnum);
                        emit errored();
                    } else {
                        Warning() << resp.method << ": at height " << bnum << " header not valid (expected hash: " << hash.toHex() << ", got hash: " << chkHash.toHex() << ")";
                        errorCode = int(bnum);
                        errorMessage = QString("hash mismatch for height %1").arg(bnum);
                        emit errored();
                    }
                } catch (const std::exception &e) {
                    Fatal() << QString("Caught exception processing block %1: %2").arg(bnum).arg(e.what());
                }
            });
        } else {
            Warning() << resp.method << ": at height " << bnum << " hash not valid (decoded size: " << hash.length() << ")";
            errorCode = int(bnum);
            errorMessage = QString("invalid hash for height %1").arg(bnum);
            emit errored();
        }
    });
}

// This has been refactored out of do_get() above to offer polymorphic subclasses the ability to also leverage
// the DownloadBlocksTask to get blocks to synch various things (such as synching the RPA index if it is detected to
// be out-of-synch due to configuration change, etc).
VarDLTaskResult DownloadBlocksTask::process_block_guts(unsigned bnum, const BlockHash &bhash, const QByteArray &rawblock,
                                                       const bitcoin::CBlock &cblock)
{
    CoTask * rpaTaskIfEnabledForThisBlock = nullptr;
    // Determine if RPA indexing is enabled for this block, and if so, ensure this->rpaTask is created and pass down a
    // pointer to it. The non-null ptr then tells PreProcessedBlock to index RPA data for this block.
    const bool rpaIsEnabledForThisBlock = rpaStartHeight >= 0 && bnum >= unsigned(rpaStartHeight);
    if (rpaIsEnabledForThisBlock) {
        if (!rpaTask) rpaTask.emplace(QString("RPA CoTask[%1]").arg(objectName()));
        rpaTaskIfEnabledForThisBlock = &*rpaTask;
    }

    auto ppb = PreProcessedBlock::makeShared(bnum, bhash, size_t(rawblock.size()), cblock, rpaTaskIfEnabledForThisBlock);

    if (rpaIsEnabledForThisBlock && bnum == unsigned(rpaStartHeight)) [[unlikely]] {
        Util::AsyncOnObject(ctl, [height = rpaStartHeight]{
            // We do this in the Controller thread to make the log look pretty, since all other logging
            // user sees at this point is from the Controller thread anyway ...
            Log() << "RPA index enabled at height: " << height;
        });
    }
    return ppb;
}

// Leverages the DownloadBlocksTask to synch the RPA index, which only needs to read the block's inputs, and is more
// lightweight than block processing via PreProcessedBlock.
struct DownloadBlocksTask_SynchRpa : DownloadBlocksTask
{
    using DownloadBlocksTask::DownloadBlocksTask;
protected:
    VarDLTaskResult process_block_guts(unsigned bnum, const BlockHash &bhash, const QByteArray &rawblock, const bitcoin::CBlock &cblock) override final;
};

VarDLTaskResult DownloadBlocksTask_SynchRpa::process_block_guts(unsigned bnum, const BlockHash &bhash,
                                                                const QByteArray &rawblock,
                                                                const bitcoin::CBlock &cblock)
{
    Controller::RpaOnlyModeDataPtr ret = std::make_shared<Controller::RpaOnlyModeData>();
    ret->height = bnum;
    ret->hash = bhash;
    ret->rawBlockSizeBytes = rawblock.size();
    const auto vtxSize = ret->nTx = cblock.vtx.size();
    Rpa::PrefixTable pt;
    for (size_t txIdx = 1 /* skip coinbase txn */; txIdx < vtxSize; ++txIdx) {
        const auto & tx = *cblock.vtx[txIdx];
        const size_t numIns = tx.vin.size();
        ret->nIns += numIns;
        for (size_t inputNum = 0; inputNum < Rpa::InputIndexLimit && inputNum < numIns; ++inputNum) {
            const auto & inp = tx.vin[inputNum];
            pt.addForPrefix(Rpa::Prefix(Rpa::Hash(inp)), txIdx);
            ++ret->nInsIndexed;
        }
        ret->nOuts += tx.vout.size();
        ++ret->nTxsIndexed;
    }
    ret->serializedPrefixTable = pt.serialize();
    return ret;
}

/// takes locks, prints to Log() every 30 seconds if there were changes
void Controller::printMempoolStatusToLog() const
{
    if (storage) {
        size_t newSize, numAddresses;
        {
            auto [mempool, lock] = storage->mempool();
            newSize = mempool.txs.size();
            numAddresses = mempool.hashXTxs.size();
        } // release mempool lock
        printMempoolStatusToLog(newSize, numAddresses, -1, false);
    }
}
// static
void Controller::printMempoolStatusToLog(size_t newSize, size_t numAddresses, double msec, bool isDebug, bool force)
{
    static std::atomic_size_t oldSize = 0, oldNumAddresses = 0;
    static std::atomic<double> lastTS = 0.;
    static std::mutex mut;
    constexpr double interval = 60.; // print once per minute if changed. (TODO: make this configurable?)
    double now = Util::getTimeSecs();
    std::lock_guard g(mut);
    if (force || (newSize > 0 && (oldSize != newSize || oldNumAddresses != numAddresses) && now - lastTS >= interval)) {
        std::unique_ptr<Log> logger(isDebug ? new Debug : new Log);
        Log & log(*logger);
        log << newSize << Util::Pluralize(" mempool tx", newSize) << " involving " << numAddresses
            << Util::Pluralize(" address", numAddresses);
        if (msec > 0.5) // only print this stat if the lock was held for >0.5 msec
            log << " (exclusive lock held for " << QString::number(msec, 'f', 3) << " msec)";
        if (!force) {
            oldSize = newSize;
            oldNumAddresses = numAddresses;
            lastTS = now;
        }
    }
}

struct Controller::StateMachine
{
    enum State : uint8_t {
        Begin=0, WaitingForChainInfo,
        GetBlocks, DownloadingBlocks, FinishedDL, // regular full synch forward, PreProcessedBlockPtr instances created in dlResults table
        DownloadingBlocks_RPA, FinishedDL_RPA, // RPA-index-only synch, RpaOnlyModeDataPtr instances created in dlResults table
        End, Failure, BitcoinDIsInHeaderDL,
        Retry, RetryInIBD,
        SynchMempool, SynchingMempool, SynchMempoolFinished,
        SynchDSPs, SynchingDSPs, SynchDSPsFinished, // happens after synch mempool; only reached if bitcoind has the dsproof rpc
    };
    State state = Begin;
    bool suppressSaveUndo = false; ///< true if bitcoind is in IBD, in which case we don't save undo info.
    int ht = -1; ///< the latest height bitcoind told us this run
    int nHeaders = -1; ///< the number of headers our bitcoind has, in the chain we are synching
    BTC::Net net = BTC::Net::Invalid;  ///< This gets set by calls to getblockchaininfo by parsing the "chain" in the resulting dict

    robin_hood::unordered_map<unsigned, VarDLTaskResult> dlResults; // mapping of height -> variant[PreProcessedBlock|PhaseABlockDataPtr|RpaOnlyModeDataPtr]
    std::atomic_size_t dlResultsApproxBytes = 0; // coarse estimate of queued in-memory payload size
    unsigned startheight = 0, ///< the height we started at
             endHeight = 0; ///< the final (inclusive) block height we expect to receive to pronounce the synch done

    std::atomic<unsigned> dlResultsHtNext = 0;  ///< the next unprocessed block height we need to process in series

    // todo: tune this
    const size_t DL_CONCURRENCY = std::max<size_t>(Util::getNPhysicalProcessors(), 1u);

    size_t nTx = 0, nIns = 0, nOuts = 0, nSH = 0;
    uint64_t nBytes = 0;

    const char * stateStr() const {
        static constexpr const char *stateStrings[] = { "Begin", "WaitingForChainInfo",
                                                        "GetBlocks", "DownloadingBlocks", "FinishedDL",
                                                        "DownloadingBlocks_RPA", "FinishedDL_RPA",
                                                        "End", "Failure", "BitcoinDIsInHeaderDL", "Retry", "RetryInIBD",
                                                        "SynchMempool", "SynchingMempool", "SynchMempoolFinished",
                                                        "Unknown" /* this should always be last */ };
        auto idx = qMin(size_t(state), std::size(stateStrings)-1);
        return stateStrings[idx];
    }

    /// Number of blocks between progress-ping log lines. Initialised from
    /// Options::logProgressInterval on StateMachine construction (see Controller::process). A
    /// value of 0 disables pings entirely; that case is special-cased to avoid modulo-by-zero
    /// in process_PrintProgress. Runtime-configurable via `log_progress_interval` config key.
    unsigned progressIntervalBlocks = Options::defaultLogProgressInterval;
    size_t nProgBlocks = 0, nProgIOs = 0, nProgTx = 0, nProgSH = 0;
    uint64_t nProgBytes = 0;
    double lastProgTs = 0., startedTs = 0.;
    static constexpr double simpleTaskTookTooLongSecs = 30.;

    /// this pointer should *not* be dereferenced (which is why it's void *), but rather is just used to filter out
    /// old/stale GetChainInfoTask responses in Controller::process()
    void * mostRecentGetChainInfoTask = nullptr;

    /// will be valid and not empty only if a zmq hashblock notification happened while we were running the block & mempool synch task
    QByteArray mostRecentZmqHashBlockNotif;

    /// will be valid and not empty only if a zmq hashtx notification happened while we were running the block & mempool synch task
    QByteArray mostRecentZmqHashTxNotif;

    // Progressive-mode log suppression state for the "Phase A at tip; skip strict catch-up" loop.
    bool phaseATipSkipPathActive = false;
    quint64 phaseATipSkipPathRepeats = 0;
    double phaseATipSkipPathLastLogTs = 0.;
};

void Controller::onPhaseAFastCaptureComplete(const bool ok, const unsigned height, const size_t nTx, const size_t nIns,
                                             const size_t nOuts, const size_t nSH, const size_t rawBlockSizeBytes,
                                             const double decodeMsec, const double appendMsec,
                                             const std::optional<quint32> blockTimeUnix)
{
    if (!sm || sm->state != StateMachine::State::DownloadingBlocks || !phaseAFastCapture.enabled)
        return;
    if (!ok) {
        Fatal() << "Phase A sharded append failed at height " << height << inconsistentStateSorry;
        sm->state = StateMachine::State::Failure;
        AGAIN();
        return;
    }
    auto &fc = phaseAFastCapture;
    if (height < fc.baseHeight || height > fc.endHeight)
        return;

    size_t pendingJobs = 0u;
    size_t queuedBytes = 0u;
    int inflightTarget = 0;
    int maxInFlight = 0;
    int minInFlight = 0;
    double appendEwmaMsec = 0.0;
    double decodeEwmaMsec = 0.0;
    unsigned adaptivePressureLevel = 0u;
    bool inflightTargetChanged = false;
    const bool adaptiveEnabled = options && options->phaseAAdaptiveEnable;
    const auto queuedBytesHigh = size_t(options ? options->phaseAQueuedBytesHighMiB : Options::defaultPhaseAQueuedBytesHighMiB) * 1024ull * 1024ull;
    const auto queuedBytesLow = size_t(options ? options->phaseAQueuedBytesLowMiB : Options::defaultPhaseAQueuedBytesLowMiB) * 1024ull * 1024ull;
    const auto flushHighMsec = options ? options->phaseAFlushHighMsec : Options::defaultPhaseAFlushHighMsec;
    const auto flushLowMsec = options ? options->phaseAFlushLowMsec : Options::defaultPhaseAFlushLowMsec;
    {
        std::lock_guard g(fc.queueMut);
        if (appendMsec >= 0.0) {
            constexpr double alpha = 0.20;
            if (!fc.haveAppendLatencySample) {
                fc.appendLatencyEwmaMsec = appendMsec;
                fc.haveAppendLatencySample = true;
            } else {
                fc.appendLatencyEwmaMsec = (1.0 - alpha) * fc.appendLatencyEwmaMsec + alpha * appendMsec;
            }
        }
        if (decodeMsec >= 0.0) {
            constexpr double alpha = 0.20;
            if (!fc.haveDecodeLatencySample) {
                fc.decodeLatencyEwmaMsec = decodeMsec;
                fc.haveDecodeLatencySample = true;
            } else {
                fc.decodeLatencyEwmaMsec = (1.0 - alpha) * fc.decodeLatencyEwmaMsec + alpha * decodeMsec;
            }
        }
        ++fc.adjustCounter;
        if (adaptiveEnabled && fc.adjustCounter >= kPhaseAAdaptiveAdjustEveryNCompletions) {
            fc.adjustCounter = 0u;
            const size_t currentPending = fc.queue.size() + fc.activeJobs;
            const bool highPressure = fc.haveAppendLatencySample
                                      && (fc.appendLatencyEwmaMsec >= flushHighMsec
                                          || currentPending >= size_t(std::max(1, fc.inFlightTarget)) * 19u / 20u
                                          || fc.queuedBytes >= queuedBytesHigh);
            const bool lowPressure = fc.haveAppendLatencySample
                                     && (fc.appendLatencyEwmaMsec <= flushLowMsec
                                         && currentPending <= size_t(std::max(1, fc.inFlightTarget)) / 2u
                                         && fc.queuedBytes <= queuedBytesLow);
            const auto oldTarget = fc.inFlightTarget;
            if (highPressure) {
                fc.inFlightTarget = std::max(fc.minInFlight, fc.inFlightTarget - 1);
                fc.adaptivePressureLevel = 2u;
            } else if (lowPressure) {
                fc.inFlightTarget = std::min(fc.maxInFlight, fc.inFlightTarget + 1);
                fc.adaptivePressureLevel = 0u;
            } else {
                fc.adaptivePressureLevel = 1u;
            }
            inflightTargetChanged = (fc.inFlightTarget != oldTarget);
            fc.slotsCv.notify_all();
        }
        pendingJobs = fc.queue.size() + fc.activeJobs;
        queuedBytes = fc.queuedBytes;
        inflightTarget = fc.inFlightTarget;
        maxInFlight = fc.maxInFlight;
        minInFlight = fc.minInFlight;
        appendEwmaMsec = fc.appendLatencyEwmaMsec;
        decodeEwmaMsec = fc.decodeLatencyEwmaMsec;
        adaptivePressureLevel = fc.adaptivePressureLevel;
    }

    // Feed adaptive downloader throttling knobs consumed by DownloadBlocksTask.
    const bool adaptiveHigh = adaptiveEnabled && (pendingJobs >= size_t(std::max(1, inflightTarget)) * 19u / 20u
                                                  || queuedBytes >= queuedBytesHigh);
    const bool adaptiveMedium = adaptiveEnabled && (pendingJobs >= size_t(std::max(1, inflightTarget)) * 2u / 3u
                                                    || queuedBytes >= queuedBytesLow);
    if (adaptiveHigh) {
        phaseAAdaptiveBacklogCap.store(kPhaseAAdaptiveBacklogCapHighPressure, std::memory_order_relaxed);
        phaseAAdaptiveExtraThrottleMsec.store(kPhaseAAdaptiveExtraThrottleHighPressureMsec, std::memory_order_relaxed);
    } else if (adaptiveMedium) {
        phaseAAdaptiveBacklogCap.store(kPhaseAAdaptiveBacklogCapMediumPressure, std::memory_order_relaxed);
        phaseAAdaptiveExtraThrottleMsec.store(kPhaseAAdaptiveExtraThrottleMediumPressureMsec, std::memory_order_relaxed);
    } else {
        phaseAAdaptiveBacklogCap.store(0u, std::memory_order_relaxed);
        phaseAAdaptiveExtraThrottleMsec.store(0u, std::memory_order_relaxed);
    }

    // [A-BlockCapture]: sharded Phase A fast-capture path. See enhancements/03 for tag spec.
    process_PrintProgress(QStringLiteral("[A-BlockCapture]"), height, nTx, nIns, nOuts, nSH,
                          rawBlockSizeBytes, false, std::nullopt, blockTimeUnix);

    const auto idx = size_t(height - fc.baseHeight);
    if (!fc.seen[idx]) {
        fc.seen[idx] = 1u;
        ++fc.completedBlocks;
    }

    while (fc.contiguousHeight < qint64(fc.endHeight)) {
        const unsigned nextHeight = unsigned(fc.contiguousHeight + 1);
        const auto nextIdx = size_t(nextHeight - fc.baseHeight);
        if (nextIdx >= fc.seen.size() || !fc.seen[nextIdx])
            break;
        fc.contiguousHeight = nextHeight;
    }

    sm->dlResultsHtNext.store(unsigned(fc.contiguousHeight + 1), std::memory_order_relaxed);

    if (!storage->isPhaseAReady() && fc.contiguousHeight >= 0
        && !(unsigned(fc.contiguousHeight) % kPhaseManifestCheckpointInterval))
        persistPhaseAManifest(kPhaseManifestStateRunning, unsigned(fc.contiguousHeight), false);

    if (!(height % 10000u) || inflightTargetChanged) {
        DebugM("[A-BlockCapture] adaptive inflight: target=", inflightTarget,
               ", min=", minInFlight, ", max=", maxInFlight,
               ", pending=", qulonglong(pendingJobs),
               ", queued_bytes=", qulonglong(queuedBytes),
               ", append_ewma_msec=", QString::number(appendEwmaMsec, 'f', 2),
               ", decode_ewma_msec=", QString::number(decodeEwmaMsec, 'f', 2),
               ", pressure_level=", adaptivePressureLevel);
    }

    if (fc.completedBlocks >= fc.totalBlocks && fc.contiguousHeight >= qint64(fc.endHeight)) {
        sm->state = StateMachine::State::FinishedDL;
        AGAIN();
        return;
    }

    // If an earlier process_DownloadingBlocks pass hit non-blocking backpressure on the current
    // frontier height, proactively retry draining now that one worker has completed and freed slots.
    const auto nextNeeded = sm->dlResultsHtNext.load(std::memory_order_relaxed);
    if (nextNeeded <= sm->endHeight && sm->dlResults.find(nextNeeded) != sm->dlResults.end()) {
        process_DownloadingBlocks();
    }
}

unsigned Controller::downloadTaskRecommendedThrottleTimeMsec(unsigned bnum) const
{
    std::shared_lock g(smLock); // this lock guarantees that 'sm' won't be deleted from underneath us
    if (sm) {
        int maxBackLog = 1000; // <--- TODO: have this be a more dynamic value based on current average blocksize.
        if (sm->net == BTC::Net::MainNet) {
            // mainnet
            if (bnum > 150'000) // beyond this height the blocks are starting to be big enough that we want to not eat memory.
                maxBackLog = 250;
            else if (bnum > 550'000 && !isSegWitCoin()) // beyond this height we may start to see 32MB blocks in the future
                maxBackLog = 100;
        } else if (sm->net == BTC::ScaleNet) {
            if (bnum > 10'000)
                maxBackLog = 10; // on ScaleNet, after block 10,000 -- we may start to hit big blocks.
        } else if (sm->net == BTC::TestNet4 || sm->net == BTC::ChipNet) {
            // nothing, use 1000 always, testnet4 & chipnet have 2MB blocks.
        } else {
            // testnet
            if (bnum > 1'300'000) // beyond this height 32MB blocks may be common, esp. in the future
                maxBackLog = isSegWitCoin() ? 250 : 100;
        }

        const unsigned adaptiveCap = phaseAAdaptiveBacklogCap.load(std::memory_order_relaxed);
        const unsigned adaptiveExtraMsec = phaseAAdaptiveExtraThrottleMsec.load(std::memory_order_relaxed);
        const bool adaptiveEnabled = options && options->phaseAAdaptiveEnable;
        const auto queuedBytesHigh = size_t(options ? options->phaseAQueuedBytesHighMiB : Options::defaultPhaseAQueuedBytesHighMiB) * 1024ull * 1024ull;
        const auto queuedBytesLow = size_t(options ? options->phaseAQueuedBytesLowMiB : Options::defaultPhaseAQueuedBytesLowMiB) * 1024ull * 1024ull;
        if (phaseAFastCapture.enabled && adaptiveCap > 0u)
            maxBackLog = std::min(maxBackLog, int(adaptiveCap));

        const size_t dlResultsBytes = sm->dlResultsApproxBytes.load(std::memory_order_relaxed);
        const size_t phaseAQueueBytes = phaseAFastCaptureQueuedBytesAtomic.load(std::memory_order_relaxed);
        const size_t totalPhaseABytes = dlResultsBytes + phaseAQueueBytes;
        const size_t hardBytes = size_t(options ? options->phaseAMemoryHardMiB : Options::defaultPhaseAMemoryHardMiB) * 1024ull * 1024ull;
        if (phaseAFastCapture.enabled && hardBytes > 0u) {
            if (totalPhaseABytes >= hardBytes) {
                // Hard watermark hit: pause downloader so decode/flush workers can drain memory, but keep this
                // bounded to avoid severe throughput oscillation.
                return 80u;
            }
            if (totalPhaseABytes >= (hardBytes * 3ull) / 4ull) {
                maxBackLog = std::min(maxBackLog, 48);
            } else if (totalPhaseABytes >= hardBytes / 2ull) {
                maxBackLog = std::min(maxBackLog, 96);
            }
        }
        if (phaseAFastCapture.enabled && adaptiveEnabled) {
            if (phaseAQueueBytes >= queuedBytesHigh)
                maxBackLog = std::min(maxBackLog, 32);
            else if (phaseAQueueBytes >= queuedBytesLow)
                maxBackLog = std::min(maxBackLog, 64);
        }

        const int diff = int(bnum) - int(sm->dlResultsHtNext.load()); // note: dlResultsHtNext is not guarded by the lock but it is an atomic value, so that's fine.
        if ( diff > maxBackLog ) {
            // Make the backoff time be from 10ms to 50ms, depending on how far in the future this block height is from
            // what we are processing.  The hope is that this enforces some order on future block arrivals and also
            // prevents excessive polling for blocks that are too far ahead of us.
            const auto base = std::min(10u + 5u*unsigned(diff - maxBackLog - 1), 50u); // TODO: also have this be tuneable
            return std::min(base + adaptiveExtraMsec, 200u);
        }
        if (phaseAFastCapture.enabled && adaptiveEnabled && adaptiveExtraMsec > 0u && diff > (maxBackLog / 2)) {
            return std::min(adaptiveExtraMsec, 50u);
        }
    }
    return 0u;
}

void Controller::rmTask(CtlTask *t)
{
    if (auto it = tasks.find(t); it != tasks.end()) {
        tasks.erase(it); // will delete object immediately
        return;
    }
    Error() << __func__ << ": Task '" << t->objectName() << "' not found! FIXME!";
}

bool Controller::isTaskDeleted(CtlTask *t) const { return tasks.count(t) == 0; }

CtlTask * Controller::add_DLBlocksTask(unsigned int from, unsigned int to, size_t nTasks, bool isRpaOnlyMode)
{
    const int rpaStartHeight = storage->getConfiguredRpaStartHeight(); // -1 here means "rpa disabled"
    const bool usePhaseAFetchRawMode = shouldUseProgressivePhaseAFastPath() && !isRpaOnlyMode && rpaStartHeight < 0;
    DownloadBlocksTask *t = [&]() -> DownloadBlocksTask * {
        if (isRpaOnlyMode)
            return newTask<DownloadBlocksTask_SynchRpa>(false, unsigned(from), unsigned(to), unsigned(nTasks),
                                                        options->bdNClients, rpaStartHeight, false, this);
        else
            return newTask<DownloadBlocksTask>(false, unsigned(from), unsigned(to), unsigned(nTasks),
                                               options->bdNClients, rpaStartHeight, usePhaseAFetchRawMode, this);
    }();
    // notify BitcoinDMgr that we are in a block download when the first task starts
    connect(t, &CtlTask::started, this, [this]{
        const auto nTasksExtant = ++nDLBlocksTasks;
        if (nTasksExtant == 1) emit downloadingBlocks(true);
        // defensive programming
        FatalAssert(size_t(nTasksExtant) <= tasks.size(), "nTasksExtant = ", nTasksExtant, ", tasks.size() = ", tasks.size(), "! FIXME!");
    });
    // when the last DownloadBlocksTask ends, notify that block download is done.
    connect(t, &CtlTask::finished, this, [this]{
        const auto nTasksRemaining = --nDLBlocksTasks;
        if (nTasksRemaining == 0) emit downloadingBlocks(false);
        // defensive programming, detect asymmetry between started/finished signals
        FatalAssert(nTasksRemaining >= 0, "nTasksRemaining = ", nTasksRemaining, "! FIXME!");
    });
    connect(t, &CtlTask::success, this, [t, this]{
        // NOTE: this callback is sometimes delivered after the sm has been reset(), so we don't check or use it here.
        if (isTaskDeleted(t)) [[unlikely]] return; // task was stopped from underneath us, this is stale.. abort.
        DebugM( "Got all blocks from: ", t->objectName(), " blockCt: ",  t->goodCt,
                " nTx,nInp,nOutp: ", t->nTx, ",", t->nIns, ",", t->nOuts);
    });
    connect(t, &CtlTask::errored, this, [t, this]{
        if (!sm || isTaskDeleted(t)) [[unlikely]] return; // task was stopped from underneath us, this is stale.. abort.
        if (sm->state == StateMachine::State::Failure) return; // silently ignore if we are already in failure
        Error() << "Task errored: " << t->objectName() << ", error: " << t->errorMessage;
        genericTaskErrored();
    });

    return t;
}

void Controller::genericTaskErrored()
{
    if (sm && sm->state != StateMachine::State::Failure) {
        sm->state = StateMachine::State::Failure;
        AGAIN();
    }
}

template <std::derived_from<CtlTask> CtlTaskT, typename ...Args>
CtlTaskT *Controller::newTask(bool connectErroredSignal, Args && ...args)
{
    CtlTaskT *task{};
    {
        auto uptr = std::make_unique<CtlTaskT>(std::forward<Args>(args)...); // idiomatic way to avoid leaks if exceptions are thrown
        task = uptr.get();
        tasks.emplace(task, std::move(uptr));
    }
    if (connectErroredSignal)
        connect(task, &CtlTask::errored, this, &Controller::genericTaskErrored);
    connect(task, &CtlTask::retryRecommended, this, [this]{  // only the SynchMempoolTask ever emits this.
        if (sm) [[likely]]
            sm->state = StateMachine::State::Retry;
        AGAIN();
    });
    Util::AsyncOnObject(this, [task, this] { // schedule start when we return to our event loop
        if (!isTaskDeleted(task))
            task->start();
    });
    return task;
}

bool Controller::checkRpaIndexNeedsSync(int tipHeight)
{
    if (!sm) [[unlikely]] { Warning() << __func__ << " called in unexpected context. FIXME!"; return false; }
    // check if fast-path early return
    if (skipRpaSanityCheck /* check disabled by previous calls */ || tipHeight < 0 /* no blockchain */)
        return false;

    const auto cf = storage->getConfiguredRpaStartHeight(); // returns -1 if Rpa index disabled
    if (cf < 0 || cf > tipHeight) {
        // - rpa is disabled if cf < 0, always skip this check from now on
        // - or rpa index will activate in the future if cf > tipHeight, and data will be populated then properly
        // In either case, always skip this check from now on
        skipRpaSanityCheck = true;
        return false;
    }
    assert(cf >= 0 && tipHeight >= 0 && cf <= tipHeight); // at this point this is true; assertion here for illustrative purposes

    if (storage->runRpaSlowCheckIfDBIsPotentiallyInconsistent(cf, tipHeight)) {
        // We ran a (slow) health check on the DB due to potential inconsistency. Reset StateMachine and try again.
        sm->state = StateMachine::State::Retry;
        AGAIN();
        return true;
    }

    const auto optRange = storage->getRpaDBHeightRange();
    int f, l;
    if (!optRange) f = l = -1; // no data
    else std::tie(f, l) = *optRange;

    auto setupDownload = [this](BlockHeight from, BlockHeight to) {
        Log() << "RPA index is missing data, re-indexing blocks " << from << " -> " << to << " ...";

        const size_t num = size_t{to - from} + 1u;
        if (to < from || num == 0u) throw std::runtime_error("Cannot download <= 0 blocks! FIXME!"); // paranoia
        const size_t nTasks = qMin(num, sm->DL_CONCURRENCY);
        sm->lastProgTs = Util::getTimeSecs();
        sm->dlResultsHtNext = sm->startheight = from;
        sm->endHeight = to;
        auto errct = std::make_shared<int>(0); // so that all the error callbacks below to share same state..
        for (size_t i = 0; i < nTasks; ++i) {
            CtlTask *t = add_DLBlocksTask(from + i, to, nTasks, true);
            // In case DL fails, we need to flag DB as needing a full check, and also retry
            connect(t, &CtlTask::errored, this, [this, errct] {
                if ((*errct)++) return; // guard to ensure we do this only once if any tasks fail
                storage->flagRpaIndexAsPotentiallyInconsistent();
            });
        }
        // advance state now. we will be called back by download task in on_putRpaIndex()
        sm->state = StateMachine::State::DownloadingBlocks_RPA;
        emit synchronizing();
        AGAIN();

    };

    const bool noData = f < 0 || l < 0;

    if (noData) {
        setupDownload(cf, tipHeight);
        return true;
    }
    if (cf < f) {
        // first block of data we have is beyond cf, download what's missing from cf -> min(f - 1, tipHeight)
        setupDownload(cf, std::min(f - 1, tipHeight));
        return true;
    }
    if (l < tipHeight) {
        // last block of data we have is before tip, download what's missing from max(cf, l + 1) -> tip
        setupDownload(std::max(cf, l + 1), tipHeight);
        return true;
    }

    if (f != cf || l != tipHeight) {
        Log() << "Clamping RPA index to height range " << cf << " -> " << tipHeight << " ...";
        storage->clampRpaEntries(cf, tipHeight);
    }

    // if we get here, it means all checks passed at least once, flag to never do checks again to save cycles
    skipRpaSanityCheck = true;

    return false;
}

void Controller::process(bool beSilentIfUpToDate)
{
    if (stopFlag) return;
    bool enablePollTimer = false;
    auto polltimeout = polltimeMS;
    stopTimer(pollTimerName);
    //DebugM("Process called...");
    if (!sm) {
        std::lock_guard g(smLock);
        sm = std::make_unique<StateMachine>();
        // Pull the per-progress-ping interval from config. Default 1000; 0 disables pings
        // entirely (guarded in process_PrintProgress).
        sm->progressIntervalBlocks = options->logProgressInterval;
    }
    using State = StateMachine::State;
    if (sm->state == State::Begin) {
        if (not didReceiveCoinDetectionFromBitcoinDMgr.load(std::memory_order_relaxed)) [[unlikely]] {
            // If we never once got told definitively what "Coin" we are on by bitcoind, then a race condition
            // can exist between our synch and RPA indexing being turned on/off automatically (for BCH). Since it's
            // generally a bad idea anyway to begin a synch without knowing if we are on BTC and/or LTC (SegWit and/or
            // MWEB extensions on deser, etc), then it's better to try again later after bitcoind tells us definitively
            // what coin we are on. Note that this branch is extremely unlikely and is only here for paranoia.
            Warning() << "This instance has not yet received any information from bitcoind as to what coin we are"
                         " on, aborting synch task (will retry later) ...";
            bitcoindmgr->requestBitcoinDInfoRefresh(); // give bitcoind a nudge and issue the RPC again
            genericTaskErrored();
            return;
        }
        auto task = newTask<GetChainInfoTask>(true, this);
        task->threadObjectDebugLifecycle = Trace::isEnabled(); // suppress debug prints here unless we are in trace mode
        sm->mostRecentGetChainInfoTask = task; // reentrancy defense mechanism for ignoring all but the most recent getchaininfo reply from bitcoind
        sm->startedTs = Util::getTimeSecs();
        sm->state = State::WaitingForChainInfo; // more reentrancy prevention paranoia -- in case we get a spurious call to process() in the future
        connect(task, &CtlTask::success, this, [this, task, beSilentIfUpToDate]{
            if (!sm || task != sm->mostRecentGetChainInfoTask || isTaskDeleted(task) || sm->state != State::WaitingForChainInfo) [[unlikely]]
                // task was stopped from underneath us and/or this response is stale.. so return and ignore
                return;
            sm->mostRecentGetChainInfoTask = nullptr;
            if (task->info.blocks < 1 && task->info.initialBlockDownload) {
                // we assume if height is still below 1, and if the ibd flag is set, that we are still synching initial
                // headers, so we mark the state as "BitcoinDIsInHeaderDL", which will retry in 5 seconds
                sm->state = State::BitcoinDIsInHeaderDL;
                AGAIN();
                return;
            }

            // Ensure genesis hash matches what we have in DB (post-initial sync only)
            if (const auto hashDaemon = bitcoindmgr->getBitcoinDGenesisHash(), hashDb = storage->genesisHash();
                    !hashDb.isEmpty() && !hashDaemon.isEmpty() && hashDb != hashDaemon) {
                Fatal() << "Bitcoind reports genesis hash: \"" << hashDaemon.toHex() << "\", which differs from our "
                        << "database: \"" << hashDb.toHex() << "\". You may have connected to the wrong bitcoind. "
                        << "To fix this issue either connect to a different bitcoind or delete this program's datadir "
                        << "to resynch.";
                return;
            }

            // Check that "chain" didn't change, and if it did, warn and save new chain to db if it's one we
            // understand.
            const auto & chain = task->info.chain;
            const auto normalizedChain = BTC::NetNameNormalize(chain);
            const auto net = BTC::NetFromName(chain);
            if (const auto dbchain = storage->getChain();
                    dbchain != normalizedChain && !normalizedChain.isEmpty() && net != BTC::Net::Invalid) {
                if (!dbchain.isEmpty()) {
                    Warning() << "Database had chain \"" << dbchain << "\", but bitcoind reports chain \"" << normalizedChain
                              << "\".  Persisting \"" << normalizedChain << "\" to database.  Please ensure that you"
                              << " are connected to the correct bitcoind instance!";
                }
                // save the normalized chain to the db, if we were able to grok it. Older versions of Fulcrum
                // will expect to see it in the DB since they use it to check sanity.  Newer versions >= 1.2.7
                // instead query bitcoind for its genesish hash and compare it to db.
                storage->setChain(normalizedChain);
            }

            sm->net = net;
            if (sm->net == BTC::Net::Invalid) [[unlikely]] {
                // Unknown chain name. This shouldn't happen but it if does, warn the user since it will make all of
                // the blockchain.address.* methods not work. This warning will spam the log so hopefully it will not
                // go unnoticed. I doubt anyone anytime soon will rename "main" or "test" or "regtest", but it pays
                // to be safe.
                Warning() << "Warning: Bitcoind reports chain: \"" << chain << "\", which is unknown to this software. "
                          << "Some protocol methods such as \"blockchain.address.*\" will not work correctly. "
                          << "Please update your software and/or report this to the developers.";
            }
            if (const auto daemonGenesisHash = bitcoindmgr->getBitcoinDGenesisHash();
                    daemonGenesisHash.size() == HashLen && storage->setGenesisHashIfEmpty(daemonGenesisHash)) {
                Log() << "Initialized in-memory genesis hash from bitcoind RPC for startup readiness.";
            }
            QByteArray tipHeader;
            const auto [tip, tipHash] = storage->latestTip(&tipHeader);
            sm->ht = task->info.blocks;
            sm->nHeaders = task->info.headers;
            if (tip == sm->ht) {
                sm->phaseATipSkipPathActive = false;
                sm->phaseATipSkipPathRepeats = 0;
                sm->phaseATipSkipPathLastLogTs = 0.;
                if (task->info.bestBlockhash == tipHash) { // no reorg
                    if (!task->info.initialBlockDownload) {
                        if (checkRpaIndexNeedsSync(tip)) {
                            // RPA index needs to download some old data from past blocks. It set up the download
                            // already and advanced the SM state, return early.
                            return;
                        }
                        // bitcoind is not in IBD, and we don't need to synch RPA, so -- proceed to next phase of
                        // emitting signals, synching mempool, turning on the network, etc.
                        // Transition to PHASE_C_READY *before* emitting upToDate so the readyToServe gate is accurate.
                        maybeTransitionToPhaseCReady(unsigned(tip), QStringLiteral("tip-already-synced"));
                        // In progressive mode we only emit upToDate (and therefore start the server) once
                        // PHASE_C_READY is set. Strict mode never flips PHASE_C_READY (readiness is implicit
                        // in block-by-block replay), so it is exempt from the phase-C gate.
                        const bool readyToServe =
                            options->progressiveBootMode == Options::ProgressiveBootMode::Strict
                            || storage->isPhaseCReady();
                        if (!beSilentIfUpToDate && readyToServe) {
                            storage->updateMerkleCache(unsigned(tip));
                            Log() << "Block height " << tip << ", up-to-date";
                            emit upToDate();
                            emit newHeader(unsigned(tip), tipHeader);
                        }
                        sm->state = State::SynchMempool; // now, move on to synch mempool
                    } else {
                        // bitcoind is in IBD (we will keep polling to see if it made progress)
                        sm->state = State::RetryInIBD;
                    }
                } else {
                    // height ok, but best block hash mismatch.. reorg
                    Warning() << "We have bestBlock " << tipHash.toHex() << ", but bitcoind reports bestBlock " << task->info.bestBlockhash.toHex() << "."
                              << " Possible reorg, will rewind back 1 block and try again ...";
                    process_DoUndoAndRetry(); // attempt to undo 1 block and try again.
                    return;
                }
            } else if (tip > sm->ht) {
                sm->phaseATipSkipPathActive = false;
                sm->phaseATipSkipPathRepeats = 0;
                sm->phaseATipSkipPathLastLogTs = 0.;
                Warning() << "We have height " << tip << ", but bitcoind reports height " << sm->ht << "."
                          << " Possible reorg, will rewind back 1 block and try again ...";
                process_DoUndoAndRetry(); // attempt to undo 1 block and try again.
                return;
            } else {
                if (shouldUseProgressivePhaseAFastPath() && isProgressivePhaseACaughtUpTo(sm->ht)) {
                    // In progressive mode, Phase A capture can be at tip even when storage->latestTip() is not.
                    // Mark readiness and avoid re-running the strict addBlock path in a tight loop.
                    if (!storage->isPhaseAReady())
                        storage->setPhaseAReady(true);
                    persistPhaseAManifest(kPhaseManifestStateReady, unsigned(sm->ht), true, true);
                    // PHASE_A_READY does not emit upToDate(); the server binds only after PHASE_C_READY
                    // (see the upToDate→SrvMgr slot guard).
                    ++sm->phaseATipSkipPathRepeats;
                    const auto now = Util::getTimeSecs();
                    constexpr double kTipSkipSummaryIntervalSecs = 60.0;
                    if (!sm->phaseATipSkipPathActive) {
                        sm->phaseATipSkipPathActive = true;
                        sm->phaseATipSkipPathLastLogTs = now;
                        Log() << "[A-BlockCapture] already at tip (" << sm->ht
                              << "), skipping strict catch-up path in progressive mode.";
                    } else if (now - sm->phaseATipSkipPathLastLogTs >= kTipSkipSummaryIntervalSecs) {
                        Log() << "[A-BlockCapture] still at tip (" << sm->ht
                              << "), continuing progressive strict-catch-up skip path; repeats in last minute="
                              << qulonglong(sm->phaseATipSkipPathRepeats);
                        sm->phaseATipSkipPathLastLogTs = now;
                        sm->phaseATipSkipPathRepeats = 0;
                    }
                    sm->state = State::End;
                    AGAIN();
                    return;
                }
                sm->phaseATipSkipPathActive = false;
                sm->phaseATipSkipPathRepeats = 0;
                sm->phaseATipSkipPathLastLogTs = 0.;
                if (checkRpaIndexNeedsSync(tip)) {
                    // RPA index needs to download some old data from past blocks. It set up the download
                    // already and advanced the SM state, return early.
                    return;
                }
                Log() << "Block height " << sm->ht << ", downloading new blocks ...";
                emit synchronizing();
                sm->state = State::GetBlocks;
                // In order to not waste disk I/O on undo info we don't need, as a performance optimization we suppress
                // saving undo (reorg) info if the following is true:
                // - bitcoind has the `initialblockdownload` flag set
                // - the current chain tip is way beyond the current height (so a reorg affecting the blocks we dl now
                //   is not likely)
                // - we have *no* undo info in the db right now (if we did we would need to save undo since the way that
                //   old undo is deleted is only when new undo is added -- hard to explain why in this comment but read
                //   the `process_VerifyAndAddBlock` code in this file to see why this last bullet point
                //   invariant must be satisfied).
                const bool hasUndo = storage->hasUndo();
                if (task->info.initialBlockDownload && !hasUndo) {
                    sm->suppressSaveUndo = sm->nHeaders > 0 && sm->ht > 0 && sm->nHeaders >= sm->ht
                                           && unsigned(sm->nHeaders - sm->ht) > storage->configuredUndoDepth();
                }
            }
            AGAIN();
        });
    } else if (sm->state == State::WaitingForChainInfo) {
        // This branch very unlikely -- I couldn't get it to happen in normal testing, but is here in case there are
        // suprious calls to process(), or in case bitcoind goes out to lunch and our process() timer fires while it
        // does so.
        if (Util::getTimeSecs() - sm->startedTs > sm->simpleTaskTookTooLongSecs) {
            // this is very unlikely but is here in case bitcoind goes out to lunch so we can reset things and try again.
            Warning() << "GetChainInfo task took longer than " << sm->simpleTaskTookTooLongSecs << " seconds to return a response. Trying again ...";
            genericTaskErrored();
        } else { DebugM("Spurious Controller::process() call while waiting for the chain info task to complete, ignoring"); }
    } else if (sm->state == State::GetBlocks) {
        FatalAssert(sm->ht >= 0, "Inconsistent state -- sm->ht cannot be negative in State::GetBlocks! FIXME!"); // paranoia

        // Fast-sync orchestration interlock: the state machine MUST NOT spawn block-download tasks
        // while any fast-sync orchestration is active — traditional addBlock() via on_putBlock()
        // would race against PhaseC-HistoryIndexBuild's writer on the shared DRA-backed CFs (headers, txnum2txhash)
        // and either trigger "TxNum file and internal txNumNext counter disagree" FATALs or (worse)
        // silently leave the DRA non-empty before PhaseC-HistoryIndexBuild even starts, causing the pre-pass's
        // `applyFastSyncBlock(0)` to find non-zero writer state and abort.
        //
        // Two flags gate this:
        //   - `fastC3Builder` — live only while the PhaseC-HistoryIndexBuild builder itself is running.
        //   - `fastSyncPipelineActive` — covers the broader orchestration window: dispatcher entry
        //     through final terminal outcome (success commit, fallback, or fatal exit). In Stage 2
        //     the auto-dump RPC can take 30 seconds to 45 minutes with fastC3Builder still null;
        //     this flag stops the state machine from dispatching downloads during that window.
        //
        // Both flags are released by the orchestrator's own terminal paths — see
        // onFastC3Finished, onReorgResult/Error/Fail, onDumpError/Fail, fallbackToProgressive.
        if (fastC3Builder || fastSyncPipelineActive) {
            DebugM("GetBlocks: deferring block download — fast-sync orchestration active "
                   "(fastC3Builder=", bool(fastC3Builder),
                   ", fastSyncPipelineActive=", fastSyncPipelineActive, ")");
            return; // process() will be re-entered from terminal callback / normal polling
        }
        size_t base = size_t(storage->latestTip().first + 1);
        const bool progressiveFastPath = shouldUseProgressivePhaseAFastPath();
        if (progressiveFastPath) {
            if (const auto cp = phaseAManifestCheckpointHeight(); cp.has_value()) {
                const size_t checkpointBase = size_t(*cp) + 1u;
                if (checkpointBase > base)
                    base = checkpointBase;
            }
        }
        const size_t tipExclusive = size_t(sm->ht) + 1u;
        if (base >= tipExclusive) {
            if (progressiveFastPath) {
                // Progressive Phase A already captured this tip (manifest checkpoint is source of truth here).
                storage->setPhaseAReady(true);
                persistPhaseAManifest(kPhaseManifestStateReady, unsigned(sm->ht), true, true);
                // PHASE_A_READY does not emit upToDate(); the server binds only after PHASE_C_READY.
                Log() << "[A-BlockCapture] reached tip at height " << sm->ht
                      << "; no additional strict block download needed.";
            }
            resetPhaseAFastCapture();
            sm->state = State::End;
            AGAIN();
            return;
        }
        const size_t num = tipExclusive - base;
        if (!storage->isPhaseAReady()) {
            persistPhaseAManifest(kPhaseManifestStateRunning,
                                  base > 0 ? std::make_optional<unsigned>(unsigned(base - 1)) : std::make_optional<unsigned>(0u),
                                  false);
        }
        const size_t nTasks = qMin(num, sm->DL_CONCURRENCY);
        sm->lastProgTs = Util::getTimeSecs();
        sm->dlResultsHtNext = sm->startheight = unsigned(base);
        sm->endHeight = unsigned(sm->ht);
        if (progressiveFastPath)
            initPhaseAFastCapture(unsigned(base), unsigned(sm->ht));
        else
            resetPhaseAFastCapture();
        for (size_t i = 0; i < nTasks; ++i) {
            add_DLBlocksTask(unsigned(base + i), unsigned(sm->ht), nTasks, false);
        }
        sm->state = State::DownloadingBlocks; // advance state now. we will be called back by download task in on_putBlock()
    } else if (sm->state == State::DownloadingBlocks || sm->state == State::DownloadingBlocks_RPA) {
        process_DownloadingBlocks();
    } else if (sm->state == State::FinishedDL || sm->state == State::FinishedDL_RPA) {
        size_t N = sm->endHeight - sm->startheight + 1;
        if (sm->state == State::FinishedDL_RPA) {
            const auto & [dataSize, dataUnit] = Util::ScaleBytes(sm->nBytes, "bytes");
            Log() << "Synched RPA index for " << N << " existing " << Util::Pluralize("block", N)
                  << ", " << QString::number(dataSize, 'f', 1) << " " << dataUnit << " downloaded"
                  << ", hashed " << sm->nIns << " " << Util::Pluralize("input", sm->nIns) << " in " << sm->nTx << " "
                  << Util::Pluralize("tx", sm->nTx) << ", added to DB ok.";
        } else {
            resetPhaseAFastCapture();
            const bool progressivePhaseA =
                options->progressiveBootMode == Options::ProgressiveBootMode::Progressive
                && !storage->isPhaseAReady();
            if (progressivePhaseA) {
                Log() << "Captured " << N << " " << Util::Pluralize("block", N) << " for Phase A with "
                      << sm->nTx << " " << Util::Pluralize("tx", sm->nTx)
                      << " (" << sm->nIns << " " << Util::Pluralize("input", sm->nIns)
                      << ", " << sm->nOuts << " " << Util::Pluralize("output", sm->nOuts)
                      << ", " << sm->nSH << Util::Pluralize(" address", sm->nSH) << ")"
                      << ", append-only capture complete.";
            } else {
                Log() << "Processed " << N << " new " << Util::Pluralize("block", N) << " with " << sm->nTx << " " << Util::Pluralize("tx", sm->nTx)
                      << " (" << sm->nIns << " " << Util::Pluralize("input", sm->nIns) << ", " << sm->nOuts << " " << Util::Pluralize("output", sm->nOuts)
                      << ", " << sm->nSH << Util::Pluralize(" address", sm->nSH) << ")"
                      << ", verified ok.";
            }
            // Marker for "Phase A" readiness: chain block processing has completed at least once.
            if (!storage->isPhaseAReady())
                storage->setPhaseAReady(true);
            persistPhaseAManifest(kPhaseManifestStateReady, sm->endHeight, true, true);
            // PHASE_A_READY does not trigger upToDate / server startup.
            if (progressivePhaseA) {
                // Release any residual download staging state before kicking off Phase B in-process.
                sm->dlResults.clear();
                sm->dlResultsApproxBytes.store(0u, std::memory_order_relaxed);
                runPhaseBProgressivePipeline(QStringLiteral("phase-a-complete"), true);
            } else {
                maybeTransitionToPhaseCReady(sm->endHeight, QStringLiteral("strict-replay-catchup"));
            }
        }
        {
            std::lock_guard g(smLock);
            sm.reset(); // go back to "Begin" state to check if any new headers arrived in the meantime
        }
        AGAIN();
    } else if (sm->state == State::Retry) {
        // normally the result of Rewinding due to reorg, retry right away.
        DebugM("Retrying task again ...");
        resetPhaseAFastCapture();
        {
            std::lock_guard g(smLock);
            sm.reset();
        }
        AGAIN();
    } else if (sm->state == State::RetryInIBD) {
        constexpr double tooFastThresh = 1.0; // seconds
        const bool tooFast = Util::getTimeSecs() - sm->startedTs < tooFastThresh;
        resetPhaseAFastCapture();
        // in either case reset the state machine
        {
            std::lock_guard g(smLock);
            sm.reset();
        }
        if (tooFast) {
            // the task was too quick -- we need to cool off and let bitcoind get more blocks before proceeding
            DebugM("bitcoind is in IBD, cooldown for ", tooFastThresh, " ", Util::Pluralize("second", tooFastThresh),
                   " to allow it to get more blocks ...");
            enablePollTimer = true;
            polltimeout = int(tooFastThresh * 1000);
        } else {
            DebugM("bitcoind is in IBD, continuing to fetch blocks ...");
            AGAIN();
        }
    } else if (sm->state == State::Failure) {
        // We will try again later via the pollTimer
        Error() << "Failed to synch blocks and/or mempool";
        resetPhaseAFastCapture();
        {
            std::lock_guard g(smLock);
            sm.reset();
        }
        enablePollTimer = true;
        emit synchFailure();
    } else if (sm->state == State::End) {
        resetPhaseAFastCapture();
        // NOTE: progressive Phase B now owns PHASE_B_READY semantics; do not auto-flip the marker here.

        if (!sm->mostRecentZmqHashBlockNotif.isEmpty()) {
            if (sm->mostRecentZmqHashBlockNotif != storage->latestTip().second) {
                // While we were synching -- a zmq notification happened -- and it told us about a block header that is
                // not our latest tip. Just to be sure, schedule us to run again immediately.
                polltimeout = 0;
                DebugM("zmq hashblock received with a (possibly) new header while we were synching, re-scheduling"
                       " another bitcoind update immediately ...");
            } else
                DebugM("zmq hashblock received while we were synching, however it matches our latest tip, ignoring ...");
        } else if (!sm->mostRecentZmqHashTxNotif.isEmpty()) {
            if (!storage->isMaybeRecentlySeenTx(sm->mostRecentZmqHashTxNotif)) {
                // While we were synching -- a zmq notification happened -- and it told us about a txhash that we
                // maybe have not yet seen. Just to be sure, schedule us to run again immediately.
                polltimeout = 0;
                DebugM("zmq hashtx received with a (possibly) new txn while we were synching, re-scheduling"
                       " another bitcoind update immediately ...");
            } else
                DebugM("zmq hashtx received while we were synching, however we have seen the txn already recently, ignoring ...");
        }
        {
            std::lock_guard g(smLock);
            sm.reset();  // great success!
        }
        enablePollTimer = true;
    } else if (sm->state == State::BitcoinDIsInHeaderDL) {
        {
            std::lock_guard g(smLock);
            sm.reset();  // great success!
        }
        enablePollTimer = true;
        Warning() << "bitcoind is still downloading headers, will try again in 5 seconds";
        polltimeout = 5 * 1000; // try again every 5 seconds
        emit synchFailure();
    } else if (sm->state == State::SynchMempool) {
        // ...

        // RPA enabled in mempool check -- we put this here because it's the best place for it.
        if (storage->isRpaEnabled()) {
            auto optTipHeight = storage->latestHeight();
            if ( ! optTipHeight) [[unlikely]] {
                // This should never happen -- is here for defensive programming purposes only.
                Fatal() << "Controller is in SynchMempool but we don't have a blockchain tip! FIXME!";
                genericTaskErrored();
                return;
            }
            // Check that mempool prefix table is enabled -- only if we passed the configured block height threshold!
            if (unsigned(storage->getConfiguredRpaStartHeight()) <= *optTipHeight) {
                if (auto [mempool, sharedLock] = storage->mempool(); !mempool.optPrefixTable) {
                    // re-lock exclusively
                    sharedLock.unlock();
                    if (auto [mutableMempool, lock] = storage->mutableMempool(); !mutableMempool.optPrefixTable) {
                        mutableMempool.optPrefixTable.emplace(); // existence of this indicates to mempool code to index RPA stuff
                    }
                }
            }
        }

        auto task = newTask<SynchMempoolTask>(true, this, storage, masterNotifySubsFlag, mempoolIgnoreTxns);
        task->threadObjectDebugLifecycle = Trace::isEnabled(); // suppress verbose lifecycle prints unless trace mode
        connect(task, &CtlTask::success, this, [this, task]{
            if (!sm || isTaskDeleted(task) || sm->state != State::SynchingMempool) [[unlikely]]
                // task was stopped from underneath us and/or this response is stale.. so return and ignore
                return;
            sm->state = State::SynchMempoolFinished;
            AGAIN();
        });
        sm->state = State::SynchingMempool;
    } else if (sm->state == State::SynchDSPs) {
        auto task = newTask<SynchDSPsTask>(false, this, storage, masterNotifySubsFlag);
        task->threadObjectDebugLifecycle = Trace::isEnabled(); // suppress verbose lifecycle prints unless trace mode
        connect(task, &CtlTask::success, this, [this, task]{
            if (!sm || isTaskDeleted(task) || sm->state != State::SynchingDSPs) [[unlikely]]
                // task was stopped from underneath us and/or this response is stale.. so return and ignore
                return;
            sm->state = State::SynchDSPsFinished;
            AGAIN();
        });
        // synch mempool task is an optional task, not critical. tolerate errors as if they were successes
        connect(task, &CtlTask::errored, this, [this, task]{
            if (!sm || isTaskDeleted(task) || sm->state != State::SynchingDSPs) [[unlikely]]
                // task was stopped from underneath us and/or this response is stale.. so return and ignore
                return;
            Warning() << "SynchDSPs RPC error, ignoring...";
            sm->state = State::SynchDSPsFinished;
            AGAIN();
        });
        sm->state = State::SynchingDSPs;
    } else if (sm->state == State::SynchingMempool || sm->state == State::SynchingDSPs) {
        // ... nothing..
    } else if (sm->state == State::SynchMempoolFinished) {
        // ...
        if (bitcoindmgr->getRpcSupportInfo().hasDSProofRPC)
            sm->state = State::SynchDSPs; // remote bitcoind has dsproof rpc, proceed to synch dsps
        else {
            emit synchedMempool();
            sm->state = State::End; // remote bitcoind lacks dsproof rpc, finish successfully
        }
        AGAIN();
    } else if (sm->state == State::SynchDSPsFinished) {
        // ...
        emit synchedMempool();
        sm->state = State::End;
        AGAIN();
    }

    if (enablePollTimer)
        callOnTimerSoonNoRepeat(polltimeout, pollTimerName, [this]{ on_Poll(); });
}

void Controller::on_Poll(std::optional<std::pair<ZmqTopic, QByteArray>> zmqNotifOpt)
{
    using enum ZmqTopic::Tag;
    if (!sm) {
        if (!zmqNotifOpt || zmqNotifOpt->first.tag == HashBlock) {
            process(true); // process immediately if non-zmq or if zmq hashblock
        } else if (timerInterval(pollTimerName) == polltimeMS) {
            // Got a zmq notif, enqueue the call to process().
            // To avoid bad interactions with the Controller, we *only* pay attention to non-hashblock zmq notifs if we
            // were in regular "polltimeMS" polling mode.
            DebugM("on_Poll: got \"", zmqNotifOpt->first.str(), "\", enqueueing process() call ...");
            callOnTimerSoonNoRepeat(0, pollTimerName, [this] { on_Poll(); }, true);
        }
    } else if (zmqNotifOpt) {
        // deferred processing for when current task completes
        auto & [topic, hash] = *zmqNotifOpt;
        switch (topic.tag) {
        case HashBlock:
            sm->mostRecentZmqHashBlockNotif = std::move(hash);
            break;
        case HashTx:
            sm->mostRecentZmqHashTxNotif = std::move(hash);
            break;
        }
    }
}

// this is called by the 3 below on_putBlock/on_putPhaseABlock/on_putRpaIndex functions to avoid boilerplate
template <typename T>
void Controller::on_putCommon(CtlTask *task, const T &p, const int expectedState, const QString &expectedStateName)
{
    const auto estimateBytes = [](const auto &ptr) -> size_t {
        using PtrT = std::decay_t<decltype(ptr)>;
        if (!ptr)
            return 0;
        if constexpr (std::is_same_v<PtrT, PreProcessedBlockPtr>) {
            const size_t est = ptr->estimatedThisSizeBytes ? ptr->estimatedThisSizeBytes : ptr->sizeBytes;
            return std::max<size_t>(est, ptr->sizeBytes);
        } else if constexpr (std::is_same_v<PtrT, PhaseABlockDataPtr>) {
            return size_t(ptr->rawBlock.size()) + sizeof(*ptr);
        } else if constexpr (std::is_same_v<PtrT, RpaOnlyModeDataPtr>) {
            return size_t(ptr->serializedPrefixTable.size()) + sizeof(*ptr) + ptr->rawBlockSizeBytes;
        } else {
            return 0;
        }
    };

    if (!sm || isTaskDeleted(task) || sm->state == StateMachine::State::Failure || stopFlag) {
        DebugM("Ignoring block ", p->height, " for now-defunct task");
        return;
    } else if (sm->state != expectedState) {
        DebugM("Ignoring put request for block ", p->height, " -- state is not \"",
               expectedStateName, "\" (", int(expectedState), ") but rather is: \"", sm->stateStr(), "\" (", int(sm->state), ")");
        return;
    }
    if (auto it = sm->dlResults.find(p->height); it != sm->dlResults.end()) {
        const size_t oldBytes = std::visit(Overloaded{
            [&](const PreProcessedBlockPtr &ppb) { return estimateBytes(ppb); },
            [&](const PhaseABlockDataPtr &raw) { return estimateBytes(raw); },
            [&](const RpaOnlyModeDataPtr &romd) { return estimateBytes(romd); },
        }, it->second);
        sm->dlResultsApproxBytes.fetch_sub(oldBytes, std::memory_order_relaxed);
    }
    sm->dlResults[p->height] = p;
    sm->dlResultsApproxBytes.fetch_add(estimateBytes(p), std::memory_order_relaxed);
    process_DownloadingBlocks();
}


// runs in our thread as the slot for putBlock
void Controller::on_putBlock(CtlTask *task, PreProcessedBlockPtr p)
{
    if (sm && shouldUseProgressivePhaseAFastPath() && phaseAFastCapture.enabled) {
        if (!isTaskDeleted(task) && sm->state == StateMachine::State::DownloadingBlocks && !stopFlag) {
            if (enqueuePhaseAFastCapture(p))
                return;
        }
    }
    on_putCommon(task, p, StateMachine::State::DownloadingBlocks, QStringLiteral("DownloadingBlocks"));
}

// runs in our thread as the slot for putRpaIndex
void Controller::on_putRpaIndex(CtlTask *task, Controller::RpaOnlyModeDataPtr p)
{
    on_putCommon(task, p, StateMachine::State::DownloadingBlocks_RPA, QStringLiteral("DownloadingBlocks_RPA"));
}

void Controller::on_putPhaseABlock(CtlTask *task, Controller::PhaseABlockDataPtr p)
{
    on_putCommon(task, p, StateMachine::State::DownloadingBlocks, QStringLiteral("DownloadingBlocks"));
}


void Controller::process_PrintProgress(const QString &verb, unsigned height, size_t nTx, size_t nIns, size_t nOuts,
                                       size_t nSH, size_t rawBlockSizeBytes, const bool showRateBytes,
                                       std::optional<double> pctOverride, std::optional<quint32> blockTimeUnix)
{
    if (!sm) [[unlikely]] return; // paranoia
    sm->nProgBlocks++;

    sm->nTx += nTx;
    sm->nIns += nIns;
    sm->nOuts += nOuts;
    sm->nSH += nSH;
    sm->nBytes += rawBlockSizeBytes;

    sm->nProgTx += nTx;
    sm->nProgIOs += nIns + nOuts;
    sm->nProgSH += nSH;
    sm->nProgBytes += rawBlockSizeBytes;
    // progressIntervalBlocks=0 disables pings entirely; guard the modulo op against zero.
    if (sm->progressIntervalBlocks > 0u && height && !(height % sm->progressIntervalBlocks)) [[unlikely]] {
        static const QString bytesUnitString = QStringLiteral("B");
        static const auto formatRate = [](double rate, QString thing, bool addComma = true) {
            QString unit = QStringLiteral("sec");
            if (thing == bytesUnitString) { // special case for B, KB, MB, etc
                std::tie(rate, thing) = Util::ScaleBytes(rate, bytesUnitString.toStdString());
            }
            if (rate < 1.0 && rate > 0.0) {
                rate *= 60.0;
                unit = QStringLiteral("min");
            }
            if (rate < 1.0 && rate > 0.0) {
                rate *= 60.0;
                unit = QStringLiteral("hour");
            }
            static const auto format = [](double rate) { return QString::number(rate, 'f', rate < 10. ? (rate < 1.0 ? 3 : 2) : 1); };
            return rate > 0.0 ? QStringLiteral("%1%2 %3/%4").arg(QString{addComma ? ", " : ""}, format(rate), thing, unit) : QString{};
        };
        const double now = Util::getTimeSecs();
        const double elapsed = std::max(now - sm->lastProgTs, 0.00001); // ensure no division by zero
        QString pctDisplay = QString::number(pctOverride ? *pctOverride
                                                         : (height*1e2) / std::max(std::max(int(sm->endHeight), sm->nHeaders), 1),
                                             'f', 1) + "%";
        const double rateBlocks = sm->nProgBlocks / elapsed;
        const double rateTx = sm->nProgTx / elapsed;
        const double rateSH = sm->nProgSH / elapsed;
        const double rateBytes = sm->nProgBytes / elapsed;
        QString blockTimeDisplay;
        if (blockTimeUnix.has_value()) {
            const auto blockTs = QDateTime::fromSecsSinceEpoch(qint64(*blockTimeUnix), QTimeZone::UTC);
            if (blockTs.isValid())
                blockTimeDisplay = QStringLiteral(" [Blk: %1]").arg(blockTs.toString(QStringLiteral("yyyy-MM-dd HH:mm:ss")));
        }
        Log() << verb << " height: " << height << ", " << pctDisplay << formatRate(rateBlocks, QStringLiteral("blocks"))
              << formatRate(rateTx, QStringLiteral("txs"))
              << formatRate(rateSH, QStringLiteral("addrs"))
              << (showRateBytes ? formatRate(rateBytes, bytesUnitString) : QString{})
              << blockTimeDisplay;
        // update/reset ts and counters
        sm->lastProgTs = now;
        sm->nProgBytes = sm->nProgBlocks = sm->nProgTx = sm->nProgIOs = sm->nProgSH = 0;
        if (!showRateBytes && !storage->isPhaseAReady() && !(height % kPhaseManifestCheckpointInterval)) {
            persistPhaseAManifest(kPhaseManifestStateRunning, height, false);
        }
    }
}

void Controller::process_DownloadingBlocks()
{
    unsigned ct [[maybe_unused]] = 0;

    bool isRpa = false;
    const auto estimateQueuedBytes = [](const auto &ptr) -> size_t {
        using PtrT = std::decay_t<decltype(ptr)>;
        if (!ptr)
            return 0;
        if constexpr (std::is_same_v<PtrT, PreProcessedBlockPtr>) {
            const size_t est = ptr->estimatedThisSizeBytes ? ptr->estimatedThisSizeBytes : ptr->sizeBytes;
            return std::max<size_t>(est, ptr->sizeBytes);
        } else if constexpr (std::is_same_v<PtrT, PhaseABlockDataPtr>) {
            return size_t(ptr->rawBlock.size()) + sizeof(*ptr);
        } else if constexpr (std::is_same_v<PtrT, RpaOnlyModeDataPtr>) {
            return size_t(ptr->serializedPrefixTable.size()) + sizeof(*ptr) + ptr->rawBlockSizeBytes;
        } else {
            return 0;
        }
    };

    for (auto it = sm->dlResults.find(sm->dlResultsHtNext); it != sm->dlResults.end() && !stopFlag; it = sm->dlResults.find(sm->dlResultsHtNext)) {
        if (auto *ppbPtr = std::get_if<PreProcessedBlockPtr>(&it->second)) {
            const size_t releasedBytes = estimateQueuedBytes(*ppbPtr);
            auto ppb = std::move(*ppbPtr);
            sm->dlResults.erase(it);
            sm->dlResultsApproxBytes.fetch_sub(releasedBytes, std::memory_order_relaxed);
            ++sm->dlResultsHtNext;

            assert(ppb->height + 1u == sm->dlResultsHtNext); // paranoia -- should never happen
            if (!process_VerifyAndAddBlock(ppb))
                return;

            // Tag the progress ping per phase so operators can grep by phase:
            //   [A-BlockCapture] = progressive Phase A sharded capture is active
            //   [C-Strict]       = traditional Phase C sequential replay
            // See enhancements/03-phase-logging-and-naming.md.
            const QString tag = shouldUseProgressivePhaseAFastPath() ? QStringLiteral("[A-BlockCapture]")
                                                                     : QStringLiteral("[C-Strict]");
            process_PrintProgress(tag, ppb->height, ppb->txInfos.size(), ppb->inputs.size(),
                                  ppb->outputs.size(), ppb->hashXAggregated.size(), ppb->sizeBytes, false,
                                  std::nullopt, quint32(ppb->header.nTime));
            ++ct;
        } else if (auto *rawPtr = std::get_if<PhaseABlockDataPtr>(&it->second)) {
            auto raw = *rawPtr;
            assert(raw->height + 1u == sm->dlResultsHtNext); // paranoia -- should never happen
            if (!shouldUseProgressivePhaseAFastPath() || !phaseAFastCapture.enabled) {
                Fatal() << "Unexpected raw Phase A block outside progressive capture mode at height " << raw->height;
                return;
            }
            if (!enqueuePhaseAFastCapture(raw)) {
                // Non-blocking backpressure: keep item in dlResults and retry after workers drain.
                auto &fc = phaseAFastCapture;
                size_t pending = 0u;
                size_t queuedBytes = 0u;
                int target = 0;
                {
                    std::lock_guard g(fc.queueMut);
                    pending = fc.queue.size() + fc.activeJobs;
                    queuedBytes = fc.queuedBytes;
                    target = fc.inFlightTarget;
                }
                const auto nowMsec = QDateTime::currentMSecsSinceEpoch();
                constexpr qint64 kDrainBlockedLogIntervalMsec = 2000;
                if (fc.lastDrainBlockedHeightLogged != raw->height
                    || (nowMsec - fc.lastDrainBlockedLogMsec) >= kDrainBlockedLogIntervalMsec) {
                    Log() << "Phase A drain waiting on backpressure: height=" << raw->height
                          << ", pending=" << qulonglong(pending)
                          << ", target=" << target
                          << ", queued_bytes=" << qulonglong(queuedBytes)
                          << ", queue_cap_bytes=" << qulonglong(fc.maxQueuedBytes);
                    fc.lastDrainBlockedHeightLogged = raw->height;
                    fc.lastDrainBlockedLogMsec = nowMsec;
                }
                break;
            }
            const size_t releasedBytes = estimateQueuedBytes(raw);
            sm->dlResults.erase(it);
            sm->dlResultsApproxBytes.fetch_sub(releasedBytes, std::memory_order_relaxed);
            ++sm->dlResultsHtNext;
            ++ct;
        } else if (auto *romdPtr = std::get_if<RpaOnlyModeDataPtr>(&it->second)) {
            const size_t releasedBytes = estimateQueuedBytes(*romdPtr);
            auto romd = std::move(*romdPtr);
            sm->dlResults.erase(it);
            sm->dlResultsApproxBytes.fetch_sub(releasedBytes, std::memory_order_relaxed);
            ++sm->dlResultsHtNext;

            assert(romd->height + 1u == sm->dlResultsHtNext); // paranoia -- should never happen
            isRpa = true;
            try {
                storage->addRpaDataForHeight(romd->height, romd->hash, romd->serializedPrefixTable);
            } catch (const std::exception &e) {
                Fatal() << "Caught exception after call to addRpaDataForHeight: " << e.what();
                return;
            }
            const double pctOverride = std::min(100.0, ((romd->height - sm->startheight + 1u) * 1e2)
                                                       / std::max(1u, (sm->endHeight - sm->startheight + 1u)));
            // [A-RpaIndex]: RPA (reverse-prefix-address) index build — a Phase-A-adjacent
            // indexing step rather than a sub-step of Phase C, hence the A-prefix.
            process_PrintProgress(QStringLiteral("[A-RpaIndex]"), romd->height, romd->nTxsIndexed, romd->nInsIndexed,
                                  0u, 0u, romd->rawBlockSizeBytes, true, pctOverride);
            ++ct;
        } else {
            Fatal() << "Unexpected download result variant state";
            return;
        }

        if (sm->dlResultsHtNext > sm->endHeight) {
            const bool progressiveFastPath = !isRpa && shouldUseProgressivePhaseAFastPath() && phaseAFastCapture.enabled;
            if (!progressiveFastPath) {
                sm->state = !isRpa ? StateMachine::State::FinishedDL : StateMachine::State::FinishedDL_RPA;
                AGAIN();
                return;
            }
            // In progressive raw-capture mode, finalization is driven by worker completion
            // callbacks (which update contiguous/captured stats and readiness). Keep the
            // state machine in DownloadingBlocks until those callbacks mark completion.
            break;
        }
    }

    // testing debug
    //if (auto backlog = sm->dlResults.size(); backlog < 100 || ct > 100) {
    //    DebugM("dlresults - processed: ", ct, ", backlog: ", backlog);
    //}
}

bool Controller::process_VerifyAndAddBlock(PreProcessedBlockPtr ppb)
{
    assert(sm);

    try {
        if (shouldUseProgressivePhaseAFastPath()) {
            // Phase A fast path (progressive mode): append-only capture, defer expensive DB indexing.
            if (!appendPhaseASegmentRecord(ppb))
                throw std::runtime_error(QString("Phase A segment capture append failed at height %1")
                                         .arg(ppb->height).toStdString());
        } else {
            const auto nLeft = qMax(sm->endHeight - (sm->dlResultsHtNext-1), 0U);
            const bool saveUndoInfo = !sm->suppressSaveUndo && int(ppb->height) > (sm->ht - int(storage->configuredUndoDepth()));

            storage->addBlock(ppb, saveUndoInfo, nLeft, masterNotifySubsFlag, options->zmqAllowHashTx);
            if (options->progressiveBootMode == Options::ProgressiveBootMode::Progressive
                && storage->isPhaseBReady() && !storage->isPhaseCReady()) {
                collectPhaseCInvariantSamples(ppb);
                updatePhaseCProgressForStrictReplay(unsigned(ppb->height), false, QStringLiteral("strict-replay-window"));
            }
            if (!appendPhaseASegmentRecord(ppb)) {
                Warning() << "Phase A segment capture append failed at height " << ppb->height
                          << "; continuing with normal indexing path";
            }
        }

    } catch (const HeaderVerificationFailure & e) {
        DebugM("addBlock exception: ", e.what());
        Log() << "Possible reorg detected at height " << ppb->height << ", rewinding 1 block and trying again ...";
        process_DoUndoAndRetry();
        return false;
    } catch (const std::exception & e) {
        // TODO: see about more graceful error and not a fatal exit. (although if we do get an error here it's pretty non-recoverable!)
        Fatal() << e.what() << inconsistentStateSorry;
        sm->state = StateMachine::State::Failure;
        // app will shut down after return to event loop.
        return false;
    }

    return true;
}

void Controller::process_DoUndoAndRetry()
{
    assert(sm);
    try {
        const auto priorTip = storage->latestTip().first;
        storage->undoLatestBlock(masterNotifySubsFlag);
        const auto newTip = storage->latestTip().first;
        if (priorTip >= 0 && newTip >= 0 && newTip < priorTip)
            notePhaseCReorgEvent(unsigned(priorTip), unsigned(newTip));
        // . <-- If we get here, rollback was successful.
        // We flag the state to retry, which retries the full download right away
        // (Note: this may eventually lead us to roll back again and again until we reorg to the sufficient depth).
        sm->state = StateMachine::State::Retry;
        AGAIN(); // schedule us again to do cleanup
    } catch (const std::exception & e) {
        Fatal() << "Failed to rewind: " << e.what() << inconsistentStateSorry;
        sm->state = StateMachine::State::Failure;
        // upon return to event loop, will shut down
    }
}

// -- CtlTask
CtlTask::CtlTask(Controller *ctl, const QString &name)
    : QObject(nullptr), ctl(ctl), reqTimeout(ctl->options->bdTimeoutMS)
{
    setObjectName(name);
    _thread.setObjectName(name);
}

CtlTask::~CtlTask() {
    if (isLifecyclePrint()) DebugM(__func__, " (", objectName(), ")");
    stop();
}

void CtlTask::on_started()
{
    ThreadObjectMixin::on_started();
    conns += connect(this, &CtlTask::success, ctl, [this]{stop();});
    conns += connect(this, &CtlTask::errored, ctl, [this]{stop();});
    conns += connect(this, &CtlTask::retryRecommended, ctl, [this]{stop();});
    conns += connect(this, &CtlTask::finished, ctl, [this]{ctl->rmTask(this);});
    process();
    emit started();
}

void CtlTask::on_finished()
{
    ThreadObjectMixin::on_finished();
    emit finished();
}

void CtlTask::on_error(const RPC::Message &resp)
{
    Warning() << resp.method << ": error response: " << resp.toJsonUtf8();
    errorCode = resp.errorCode();
    errorMessage = resp.errorMessage();
    emit errored();
}
void CtlTask::on_error_retry(const RPC::Message &resp, const char *msg)
{
    Log() << resp.method << ": " << msg << ", retrying ...";
    emit retryRecommended();
}
void CtlTask::on_failure(const RPC::Message::Id &id, const QString &msg)
{
    Warning() << id << ": FAIL: " << msg;
    errorCode = id.toInt();
    errorMessage = msg;
    emit errored();
}
quint64 CtlTask::submitRequest(const QString &method, const QVariantList &params, const ResultsF &resultsFunc,
                               const ErrorF &errorFunc)
{
    quint64 id = IdMixin::newId();
    using ErrorF = BitcoinDMgr::ErrorF;
    using MsgCRef = const RPC::Message &;
    ctl->bitcoindmgr->submitRequest(this, id, method, params,
                                    resultsFunc,
                                    !errorFunc
                                        ? ErrorF([this](MsgCRef m){ on_error(m); }) // more common case, just emit error on RPC error reply
                                        : errorFunc,
                                    [this](const RPC::Message::Id &id, const QString &msg){ on_failure(id, msg); },
                                    reqTimeout);
    return id;
}



// --- Controller stats
auto Controller::stats() const -> Stats
{
    // "Servers"
    auto st = QVariantMap{{ "Server Manager", srvmgr ? srvmgr->statsSafe() : QVariant() }};

    // "BitcoinD's"
    st["Bitcoin Daemon"] = bitcoindmgr->statsSafe();

    // "Controller" (self)
    QVariantMap m;
    const auto tipInfo = storage->latestTip();
    m["Header count"] = tipInfo.first+1;
    m["Chain"] = storage->getChain();
    m["Coin"] = storage->getCoin();
    m["Chain tip"] = tipInfo.second.toHex();
    m["UTXO set"] = qlonglong(storage->utxoSetSize());
    m["UTXO set bytes"] = QString::number(storage->utxoSetSizeMB(), 'f', 3) + " MB";
    const auto txnum = qlonglong(storage->getTxNum());
    m["TxNum"] = txnum;
    m["TxNum -> TxHash (latest)"] = txnum ? storage->hashForTxNum(TxNum(txnum-1), false, nullptr, true).value_or("").toHex() : QVariant();
    const auto phaseBCp = phaseBManifestCheckpointHeight();
    const auto phaseCCp = phaseCManifestCheckpointHeight();
    const QString phaseName = storage->isPhaseCReady() ? kPhaseManifestStateCReady
                              : (storage->isPhaseBReady() ? kPhaseManifestStateCRunning
                                                          : (storage->isPhaseAReady() ? kPhaseManifestStateBRunning
                                                                                      : kPhaseManifestStateBootstrap));
    QVariant phaseTipHeight;
    if (storage->isPhaseCReady())
        phaseTipHeight = phaseCCp.has_value() ? QVariant(*phaseCCp) : QVariant(tipInfo.first >= 0 ? tipInfo.first : -1);
    else if (storage->isPhaseBReady())
        phaseTipHeight = phaseCCp.has_value() ? QVariant(*phaseCCp)
                       : (phaseBCp.has_value() ? QVariant(*phaseBCp) : QVariant(tipInfo.first >= 0 ? tipInfo.first : -1));
    else if (storage->isPhaseAReady())
        phaseTipHeight = phaseBCp.has_value() ? QVariant(*phaseBCp)
                       : (phaseAManifestCheckpointHeight().has_value() ? QVariant(*phaseAManifestCheckpointHeight())
                                                                        : QVariant(tipInfo.first >= 0 ? tipInfo.first : -1));
    m["Progressive Boot"] = QVariantMap{
        { "mode", options->progressiveBootModeString() },
        { "phase", phaseName },
        { "phase_tip_height", phaseTipHeight },
        { "fully_indexed_height", storage->isPhaseCReady() && tipInfo.first >= 0 ? QVariant(tipInfo.first) : QVariant() },
        { "PHASE_A_READY", storage->isPhaseAReady() },
        { "PHASE_B_READY", storage->isPhaseBReady() },
        { "PHASE_C_READY", storage->isPhaseCReady() },
        { "phase_manifest", phaseAManifestSnapshot() },
        { "phase_b_checkpoint_height", phaseBCp.has_value() ? QVariant(*phaseBCp) : QVariant() },
        { "phase_c_checkpoint_height", phaseCCp.has_value() ? QVariant(*phaseCCp) : QVariant() },
    };
    if (sm) {
        QVariantMap m2;
        m2["State"] = sm->stateStr();
        m2["Height"] = sm->ht;
        if (const auto nDL = nBlocksDownloadedSoFar(); nDL > 0)
            m2["Blocks downloaded this run"] = qlonglong(nDL);
        if (const auto [ntx, nin, nout] = nTxInOutSoFar(); ntx > 0) {
            m2["Txs seen this run"] = QVariantMap({
                { "nTx" , qlonglong(ntx) },
                { "nIns", qlonglong(nin) },
                { "nOut", qlonglong(nout) }
            });
        }
        const size_t backlogBlocks = sm->dlResults.size();
        if (backlogBlocks) {
            QVariantMap m3;
            m3["numBlocks"] = qulonglong(backlogBlocks);
            m3["approxQueuedBytes"] = QString("%1 MB").arg(QString::number(double(sm->dlResultsApproxBytes.load(std::memory_order_relaxed)) / 1e6, 'f', 3));
            m3["phaseAQueueBytes"] = QString("%1 MB").arg(QString::number(double(phaseAFastCaptureQueuedBytesAtomic.load(std::memory_order_relaxed)) / 1e6, 'f', 3));
            size_t backlogBytes = 0, backlogTxs = 0, backlogInMemoryBytes = 0;
            for (const auto & [height, varResult] : sm->dlResults) {
                std::visit(Overloaded{
                    [&](const PreProcessedBlockPtr &ppb) {
                        backlogBytes += ppb->sizeBytes;
                        backlogTxs += ppb->txInfos.size();
                        backlogInMemoryBytes += ppb->estimatedThisSizeBytes;
                    },
                    [&](const PhaseABlockDataPtr &raw) {
                        backlogBytes += raw->rawBlockSizeBytes;
                        backlogInMemoryBytes += raw->rawBlock.size() + sizeof(*raw);
                    },
                    [&](const RpaOnlyModeDataPtr &romd) {
                        backlogBytes += romd->rawBlockSizeBytes;;
                        backlogTxs += romd->nTx;
                        backlogInMemoryBytes += romd->serializedPrefixTable.size() + sizeof(*romd);
                    }
                }, varResult);
            }
            m3["in-memory (est.)"] = QString("%1 MB").arg(QString::number(double(backlogInMemoryBytes) / 1e6, 'f', 3));
            m3["block bytes"] = QString("%1 MB").arg(QString::number(double(backlogBytes) / 1e6, 'f', 3));
            m3["numTxs"] = qulonglong(backlogTxs);
            m2["BackLog"] = m3;
        } else {
            m2["BackLog"] = QVariant(); // null
        }
        m["StateMachine"] = m2;
    } else
        m["StateMachine"] = QVariant(); // null
    m["activeTimers"] = activeTimerMapForStats();
    QVariantList l;
    { // task list
        for (const auto & [task, ign] : tasks) {
            Q_UNUSED(ign)
            l.push_back(QVariantMap{{ task->objectName(), QVariantMap{
                {"age", QString("%1 sec").arg(task->elapsed.secsStr())} ,
                {"progress" , QString("%1%").arg(QString::number(task->lastProgress*100.0, 'f', 1)) }}
            }});
        }
        Util::updateMap(m, QVariantMap{{"tasks" , l}});
    }
    { // ZMQ
        QVariantMap m2;
        for (const auto & [topic, state] : zmqs) {
            if (state.notifier && state.notifier->isRunning()) {
                QVariantMap m3;
                m3["address"] = state.lastKnownAddr;
                m3["notifications"] = static_cast<qulonglong>(state.notifCt);
                m2[topic.str()] = m3;
            }
        }
        m["ZMQ Notifiers (active)"] = m2;
    }
    st["Controller"] = m;
    st["Storage"] = storage->statsSafe();
    QVariantMap misc;
    misc["Job Queue (Thread Pool)"] = ::AppThreadPool()->stats();
    st["Misc"] = misc;
    st["SubsMgr"] = storage->subs()->statsSafe(kDefaultTimeout/2);
    st["SubsMgr (DSPs)"] = storage->dspSubs()->statsSafe(kDefaultTimeout/4);
    st["SubsMgr (Txs)"] = storage->txSubs()->statsSafe(kDefaultTimeout/4);
    // Config (Options) map
    st["Config"] = options->toMap();
    { // Process memory usage
        const auto mu = Util::getProcessMemoryUsage();
        st["Memory Usage"] = QVariantMap{
            { "physical kB", std::round((mu.phys / 1024.0) * 100.0) / 100.0 },
            { "virtual kB", std::round((mu.virt / 1024.0) * 100.0) / 100.0 },
        };
    }

    // grab jemalloc stats, if any
    st["Jemalloc"] = App::jemallocStats();

    // grab simdjson stats, if any
    st["simdjson"] = App::simdJsonStats();

    return st;
}

QVariantMap Controller::progressStatus() const
{
    // Called on Controller's own thread. Returns a concise operator-facing progress blob.
    // Designed for the `/progress` HTTP endpoint: stable shape, no churn from internal metrics.
    //
    // Field notes:
    //   - `phase` is a derived string. See the derivation ladder in the body.
    //   - `daemon_height` is the last-observed bitcoind tip (populated by the polling state
    //     machine). Can lag a few seconds behind bitcoind's actual tip. null when unknown.
    //   - `pct` is null until we have both `current_height >= 0` and `daemon_height > 0`.
    //   - `phase_markers` exposes the three durable phase markers; these are the ground truth.

    QVariantMap out;
    if (!storage) {
        out["mode"] = options->progressiveBootModeString();
        out["phase"] = "Bootstrap";
        return out;
    }

    const auto [currentTip, _tipHash] = storage->latestTip();
    (void)_tipHash;
    const bool phaseA = storage->isPhaseAReady();
    const bool phaseB = storage->isPhaseBReady();
    const bool phaseC = storage->isPhaseCReady();
    const bool progressiveMode =
        options->progressiveBootMode == Options::ProgressiveBootMode::Progressive;

    // Daemon height: peek at the state-machine's latest observed value. sm lives behind
    // smLock; use a shared lock since we only read.
    std::optional<qint64> daemonHeight;
    {
        std::shared_lock g(smLock);
        if (sm && sm->ht >= 0)
            daemonHeight = sm->ht;
    }

    // Whether the operator-facing contract is "phase C equivalent done." Strict mode never
    // flips PHASE_B_READY / PHASE_C_READY (its readiness is implicit in block-by-block
    // replay — see commit 2), so gate strict mode's completion on tip-match instead.
    const bool syncComplete = progressiveMode
        ? phaseC
        : (daemonHeight.has_value() && currentTip >= 0 && currentTip >= *daemonHeight);

    // Derive phase string. Branch by mode: the progressive ladder uses phase markers; strict
    // mode uses a simpler tip-match heuristic (PHASE_*_READY markers are never flipped in
    // strict mode, so testing them would pin strict-mode /progress at "PhaseB-TxhashIndex"
    // forever).
    QString phaseName;
    if (progressiveMode) {
        //   - no phase A: Bootstrap or PhaseA-BlockCapture (we're capturing)
        //   - phase A done, phase B not done: PhaseB-TxhashIndex
        //   - phase B done, phase C not done: PhaseC-* (fast-sync in progress)
        //   - phase C done, but tip not synced yet: PhaseC-TipCatchup
        //   - phase C done + tip synced: UpToDate
        if (!phaseA) {
            phaseName = currentTip < 0 ? QStringLiteral("Bootstrap")
                                       : QStringLiteral("PhaseA-BlockCapture");
        } else if (!phaseB) {
            phaseName = QStringLiteral("PhaseB-TxhashIndex");
        } else if (!phaseC) {
            // Phase C fast-sync subphase. The sub-phase is tracked in fastSyncPipelineActive +
            // fastSyncState, but surfacing that cleanly would require locking the state machine
            // for each field. Collapse to the umbrella string for the status blob; operators
            // who want finer granularity can `tail -f` the log for [C-*] tags.
            phaseName = QStringLiteral("PhaseC");
        } else {
            if (daemonHeight.has_value() && currentTip >= 0 && *daemonHeight > currentTip)
                phaseName = QStringLiteral("PhaseC-TipCatchup");
            else
                phaseName = QStringLiteral("UpToDate");
        }
    } else {
        // Strict mode: phase markers aren't set, so use tip-match as the completion signal.
        if (currentTip < 0)
            phaseName = QStringLiteral("Bootstrap");
        else if (!daemonHeight.has_value())
            phaseName = QStringLiteral("Syncing");
        else if (currentTip >= *daemonHeight)
            phaseName = QStringLiteral("UpToDate");
        else
            phaseName = QStringLiteral("Syncing");
    }

    // Percentage complete. Only meaningful if we know the target.
    QVariant pct;
    if (syncComplete && daemonHeight.has_value() && currentTip >= *daemonHeight) {
        pct = 100.0;
    } else if (daemonHeight.has_value() && *daemonHeight > 0 && currentTip >= 0) {
        const double num = double(currentTip);
        const double denom = double(*daemonHeight);
        pct = std::round(num * 10000.0 / denom) / 100.0;
    }

    out["mode"] = options->progressiveBootModeString();
    out["phase"] = phaseName;
    out["phase_complete"] = syncComplete;
    out["current_height"] = currentTip >= 0 ? QVariant(currentTip) : QVariant();
    out["daemon_height"] = daemonHeight.has_value() ? QVariant(qlonglong(*daemonHeight)) : QVariant();
    out["pct"] = pct;
    out["phase_markers"] = QVariantMap{
        { "PHASE_A_READY", phaseA },
        { "PHASE_B_READY", phaseB },
        { "PHASE_C_READY", phaseC },
    };
    return out;
}

QVariantMap Controller::progressStatusSafe(const int timeout_ms) const
{
    try {
        return Util::LambdaOnObject<QVariantMap>(
            this, [this]{ return progressStatus(); }, timeout_ms);
    } catch (const std::exception &e) {
        DebugM("progressStatusSafe dispatch failed: ", e.what());
        return QVariantMap{{ "error", e.what() }};
    }
}

auto Controller::debug(const StatsParams &p) const -> Stats // from StatsMixin
{
    QVariantMap ret;
    bool ok;
    const auto t0 = Util::getTimeNS();
    if (const auto txnum = p.value("txnum").toULong(&ok); ok) {
        QVariantMap m;
        auto hash = storage->hashForTxNum(txnum).value_or(QByteArray());
        auto opt = storage->heightForTxNum(txnum);
        m["tx_hash"] = Util::ToHexFast(hash);
        m["height"] = opt.has_value() ? int(*opt) : -1;
        ret["txnum_debug"] = m;
    }
    if (const auto sh = QByteArray::fromHex(p.value("sh").toLatin1()); sh.length() == HashLen) {
        QVariantList l;

        auto items = storage->getHistory(sh, true, true);
        for (const auto & item : items) {
            QVariantMap m;
            m["tx_hash"] = Util::ToHexFast(item.hash);
            m["height"] = item.height;
            if (item.fee.has_value())
                m["fee"] = qlonglong(*item.fee / item.fee->satoshi());
            l.push_back(m);
        }
        ret["sh_debug"] = l;
    }
    if (const auto hashx = QByteArray::fromHex(p.value("unspent").toLatin1()); hashx.length() == HashLen) {
        QVariantList l;

        const auto items = storage->listUnspent(hashx, Storage::TokenFilterOption::IncludeTokens);
        for (const auto & item : items)
            l.push_back(Server::unspentItemToVariantMap(item));
        ret["unspent_debug"] = l;
    }
    if (p.contains("utxo_stats")) {
        // Note: This is slow and times-out on mainnet or even testnet3. Was mainly used for testing on chipnet.
        const auto stats = storage->calcUTXOSetStats([](size_t ctr){ DebugM("utxo_stats: progress counter = ", ctr); });
        QVariantMap m;
        m["block_height"] = qlonglong(stats.block_height);
        m["block_hash"] = QString::fromLatin1(stats.block_hash.toHex());
        m["utxo_db_ct"] = qlonglong(stats.utxo_db_ct);
        m["utxo_db_size_bytes"] = qlonglong(stats.utxo_db_size_bytes);
        m["utxo_db_shasum"] = QString::fromLatin1(stats.utxo_db_shasum.toHex());
        m["shunspent_db_ct"] = qlonglong(stats.shunspent_db_ct);
        m["shunspent_db_size_bytes"] = qlonglong(stats.shunspent_db_size_bytes);
        m["shunspent_db_shasum"] = QString::fromLatin1(stats.shunspent_db_shasum.toHex());
        ret["utxo_stats"] = m;
    }
    if (p.contains("mempool")) {
        auto [mempool, lock] = storage->mempool();
        ret["mempool_debug"] = mempool.dump();
    }
    if (p.contains("subs")) {
        const auto timeLeft = kDefaultTimeout - (Util::getTime() - t0/1000000) - 50;
        ret["subscriptions"] = storage->subs()->debugSafe(p, std::max(5, int(timeLeft)));
    }
    if (p.contains("dspsubs")) {
        const auto timeLeft = kDefaultTimeout - (Util::getTime() - t0/1000000) - 50;
        ret["subscriptions (DSProof)"] = storage->dspSubs()->debugSafe(p, std::max(5, int(timeLeft)));
    }
    if (p.contains("txsubs")) {
        const auto timeLeft = kDefaultTimeout - (Util::getTime() - t0/1000000) - 50;
        ret["subscriptions (Txs)"] = storage->txSubs()->debugSafe(p, std::max(5, int(timeLeft)));
    }
    const auto elapsed = Util::getTimeNS() - t0;
    ret["elapsed"] = QString::number(elapsed/1e6, 'f', 6) + " msec";
    return ret;
}

size_t Controller::nBlocksDownloadedSoFar() const
{
    size_t ret = 0;
    for (const auto & [task, ign] : tasks) {
        Q_UNUSED(ign)
        auto t = dynamic_cast<DownloadBlocksTask *>(task);
        if (t)
            ret += t->nSoFar();
    }
    return ret;
}

std::tuple<size_t, size_t, size_t> Controller::nTxInOutSoFar() const
{
    size_t nTx = 0, nIn = 0, nOut = 0;
    for (const auto & [task, ign] : tasks) {
        Q_UNUSED(ign)
        auto t = dynamic_cast<DownloadBlocksTask *>(task);
        if (t) {
            nTx += t->nTx;
            nIn += t->nIns;
            nOut += t->nOuts;
        }
    }
    return {nTx, nIn, nOut};
}

void Controller::zmqTopicStart(ZmqTopic t)
{
    if (!ZmqSubNotifier::isAvailable()) {
        DebugM(__func__, ": zmq unavailable, ignoring start request");
        if (auto *state = zmqs.find(t)) {
            state->notifier.reset(); // ensure it's dead -- should never be alive in this case (indicates a bug).
            zmqs.erase(t);
        }
        return;
    }
    auto &state = zmqs[t];
    if (!state.notifier) {
        // first time through, create a new notifier
        state.notifier = std::make_unique<ZmqSubNotifier>(this);
        state.notifier->setObjectName(QString("ZMQ Notifier (%1)").arg(t.str()));
        // connect signals
        conns += connect(state.notifier.get(), &ZmqSubNotifier::errored, this, [t](const QString &errMsg){
            Warning() << "zmqNotifier \"" << t.str() << "\": " << errMsg;
        });
        conns += connect(state.notifier.get(), &ZmqSubNotifier::gotMessage, this, [this, t](const QString &topic, const QByteArrayList &parts) {
            std::optional<std::pair<ZmqTopic, QByteArray>> optPair;
            if (Debug::isEnabled()) {
                Debug d;
                d << "got zmq " << topic << " notification: ";
                int i = 0;
                for (const auto & part : parts) {
                    if (i++) d << ", ";
                    if (i == 1) // topic string
                        d << QString(part);
                    else if (i == 3) // sequence number (little endian)
                        d << bitcoin::ReadLE32(reinterpret_cast<const uint8_t *>(part.constData()));
                    else { // block or tx hash (binary, big endian byte order)
                        optPair.emplace(t, part);
                        d << QString(Util::ToHexFast(part));
                    }
                 }
            }
            if (!optPair && parts.size() >= 2) {
                const auto &part = parts[1]; // blockhash or txhash is second element
                if (part.size() == 32) // ensure proper format
                    optPair.emplace(t, part); // this is already in big endian order (which is how we also store them)
            }
            if (!optPair) [[unlikely]]
                Error() << "Unexpected format: got zmq " << topic << " notification but it is missing the hash!";
            else {
                if (auto *state = zmqs.find(t)) [[likely]]
                    ++state->notifCt; // this branch should always be taken
                else
                    Error() << "INTERNAL ERROR: Missing ZmqPvt::TopicState object for \"" << topic << "\"!. FIXME!";
            }
            // notify (may end up calling this->process())
            on_Poll(std::move(optPair));
        });
    }
    if (state.notifier->isRunning())
        state.notifier->stop();
    if (state.lastKnownAddr.isEmpty()) {
        DebugM(__func__, ": zmq ", t.str(), " address is empty, ignoring start request");
        return;
    }
    if (!state.didLogStartup) {
        state.didLogStartup = true;
        Log() << "Starting " << state.notifier->objectName() << " ...";
    }
    if (!state.notifier->start(state.lastKnownAddr, t.str(), 30 * 60 * 1000 /* idle timeout: 30 mins in msecs */)) {
        Warning() << __func__ << ": start failed";
    }
}

void Controller::zmqTopicStop(ZmqTopic t)
{
    if (auto *state = zmqs.find(t); state && state->notifier && state->notifier->isRunning()) {
        state->notifier->stop();
    }
}

void Controller::zmqStartAllKnown()
{
    for (const auto & [topic, state] : zmqs)
        if (!state.lastKnownAddr.isEmpty())
            zmqTopicStart(topic);
}

void Controller::zmqStopAll(bool cleanup)
{
    for (auto & [topic, state] : zmqs) {
        zmqTopicStop(topic);
        if (cleanup && state.notifier) {
            Log() << "Stopping " << state.notifier->objectName() << " ...";
            state.notifier.reset();
        }
    }
}

const char *Controller::ZmqPvt::Topic::str() const noexcept
{
    switch (tag) {
    case HashBlock: return "hashblock";
    case HashTx: return "hashtx";
    }
    return "unknown";
}

Controller::ZmqPvt::TopicState::~TopicState() {}
Controller::ZmqPvt::~ZmqPvt() {}
auto Controller::ZmqPvt::operator[](Topic t) -> TopicState & { return map[t]; }
size_t Controller::ZmqPvt::erase(Topic t) { return map.erase(t); }

// --- Debug dump support
void Controller::dumpScriptHashes(const QString &fileName)
{
    if (!storage)
        throw InternalError("Dump: Storage is not started");
    QFile outFile(fileName);
    if (!outFile.open(QIODevice::WriteOnly|QIODevice::Text|QIODevice::Truncate))
        throw BadArgs(QString("Dump: Output file \"%1\" could not be opened for writing").arg(fileName));
    Log() << "Dump: " << "writing all known script hashes from db to \"" << fileName << "\" (this may take some time) ...";
    const auto t0 = Util::getTimeSecs();
    const auto count = storage->dumpAllScriptHashes(&outFile, 2, 0, [](size_t ctr){
        const QString text(QString("Dump: wrote %1 scripthashes so far ...").arg(ctr));
        if (ctr && !(ctr % 1000000))
            Log() << text;
        else
            DebugM(text);
    });
    outFile.flush();
    outFile.close();
    Log() << "Dump: wrote " << count << Util::Pluralize(" script hash", count) << " to \"" << fileName << "\""
          << " in " << QString::number(Util::getTimeSecs() - t0, 'f', 1) << " seconds"
          <<" (" << QString::number(outFile.size()/1e6, 'f', 3) << " MB)";
    emit dumpScriptHashesComplete();
}
