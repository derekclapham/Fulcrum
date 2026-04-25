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
#include "PhaseADerived.h"

#include <QByteArray>
#include <QFile>
#include <QSaveFile>

#include <cstring>

namespace {

// IEEE CRC32 over the bytes of `[data, data+len)`. Self-contained to keep this
// module independent of Controller.cpp's private helpers; the implementation
// mirrors the table-driven version used there.
quint32 crc32Ieee(const char *data, const size_t len)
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

// Little-endian pack helpers. We always serialise LE regardless of host byte
// order so the file is portable across architectures (rocksdb does the same).
void packU32LE(char *out, quint32 v)
{
    out[0] = char(v & 0xFFu);
    out[1] = char((v >> 8) & 0xFFu);
    out[2] = char((v >> 16) & 0xFFu);
    out[3] = char((v >> 24) & 0xFFu);
}

void packU64LE(char *out, quint64 v)
{
    for (int i = 0; i < 8; ++i)
        out[i] = char((v >> (8 * i)) & 0xFFu);
}

quint32 unpackU32LE(const char *in)
{
    return (quint32(quint8(in[0])))
         | (quint32(quint8(in[1])) << 8)
         | (quint32(quint8(in[2])) << 16)
         | (quint32(quint8(in[3])) << 24);
}

quint64 unpackU64LE(const char *in)
{
    quint64 r = 0;
    for (int i = 0; i < 8; ++i)
        r |= quint64(quint8(in[i])) << (8 * i);
    return r;
}

constexpr int kHeaderSize = 32;  // magic(4) + schema(4) + end_height(4) + reserved(4) + total_txs(8) + payload_size(8)
constexpr int kCrcSize = 4;
constexpr int kHashSize = 32;
constexpr int kEntryPayloadSize = 8 + kHashSize; // txNum0 (u64) + blockHash (32 bytes)

} // namespace

namespace PhaseADerived {

bool write(const QString &path, const DerivedData &data, QString *errorOut)
{
    // --- Pre-flight: caller must have populated both vectors consistently.
    const size_t expectedEntries = size_t(data.endHeight) + 1u;
    if (data.txNum0ByHeight.size() != expectedEntries) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: txNum0ByHeight size %1 != endHeight+1 (%2)")
                                      .arg(data.txNum0ByHeight.size()).arg(expectedEntries);
        return false;
    }
    if (data.blockHashByHeight.size() != expectedEntries) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: blockHashByHeight size %1 != endHeight+1 (%2)")
                                      .arg(data.blockHashByHeight.size()).arg(expectedEntries);
        return false;
    }
    for (size_t i = 0; i < expectedEntries; ++i) {
        if (data.blockHashByHeight[i].size() != kHashSize) {
            if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: blockHashByHeight[%1] has size %2 (expected %3)")
                                          .arg(i).arg(data.blockHashByHeight[i].size()).arg(kHashSize);
            return false;
        }
    }
    const quint64 payloadSize = quint64(expectedEntries) * quint64(kEntryPayloadSize);

    // --- Serialise header into a small buffer.
    char header[kHeaderSize]{};
    std::memcpy(header, kMagic, 4);
    packU32LE(header + 4, kSchemaVersion);
    packU32LE(header + 8, data.endHeight);
    packU32LE(header + 12, 0u);  // reserved
    packU64LE(header + 16, data.totalTxCount);
    packU64LE(header + 24, payloadSize);

    // --- Running CRC includes the header and every payload byte.
    // We compute it incrementally to avoid a full-buffer second pass in memory.
    // The CRC32 table-driven implementation above is stateless, so we emulate
    // a running accumulator by recomputing over growing prefixes would be
    // quadratic. Instead we inline a step-wise variant local to this function.
    static quint32 kCrcTable[256]{};
    static bool kCrcInit = false;
    if (!kCrcInit) {
        for (quint32 i = 0; i < 256; ++i) {
            quint32 c = i;
            for (int j = 0; j < 8; ++j)
                c = (c & 1u) ? (0xEDB88320u ^ (c >> 1u)) : (c >> 1u);
            kCrcTable[i] = c;
        }
        kCrcInit = true;
    }
    auto crcStep = [](quint32 c, const char *buf, size_t n) {
        for (size_t i = 0; i < n; ++i)
            c = kCrcTable[(c ^ quint8(buf[i])) & 0xFFu] ^ (c >> 8u);
        return c;
    };
    quint32 crc = 0xFFFFFFFFu;
    crc = crcStep(crc, header, kHeaderSize);

    // --- Open the output file (atomic via QSaveFile).
    QSaveFile sf(path);
    if (!sf.open(QIODevice::WriteOnly)) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: cannot open %1 for writing: %2")
                                      .arg(path).arg(sf.errorString());
        return false;
    }
    if (sf.write(header, kHeaderSize) != kHeaderSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: short write on header: %1").arg(sf.errorString());
        return false;
    }

    // --- Write the txNum0 array in LE.
    {
        QByteArray buf;
        buf.resize(int(expectedEntries * 8u));
        char *p = buf.data();
        for (size_t i = 0; i < expectedEntries; ++i)
            packU64LE(p + i * 8u, data.txNum0ByHeight[i]);
        if (sf.write(buf) != buf.size()) {
            if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: short write on txNum0 array: %1").arg(sf.errorString());
            return false;
        }
        crc = crcStep(crc, buf.constData(), size_t(buf.size()));
    }

    // --- Write the block-hash array (32 bytes each).
    {
        // Chunked write to cap intermediate memory at ~4 MiB rather than
        // materialising 30+ MiB of hashes twice.
        constexpr int kChunkEntries = 128 * 1024; // 4 MiB at 32 bytes each
        QByteArray chunk;
        chunk.reserve(kChunkEntries * kHashSize);
        size_t written = 0;
        while (written < expectedEntries) {
            const size_t take = std::min<size_t>(kChunkEntries, expectedEntries - written);
            chunk.clear();
            chunk.reserve(int(take * kHashSize));
            for (size_t i = 0; i < take; ++i)
                chunk.append(data.blockHashByHeight[written + i]);
            if (sf.write(chunk) != chunk.size()) {
                if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: short write on hash array: %1").arg(sf.errorString());
                return false;
            }
            crc = crcStep(crc, chunk.constData(), size_t(chunk.size()));
            written += take;
        }
    }

    // --- Final: trailing CRC.
    crc ^= 0xFFFFFFFFu;
    char crcBuf[kCrcSize];
    packU32LE(crcBuf, crc);
    if (sf.write(crcBuf, kCrcSize) != kCrcSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: short write on trailing CRC: %1").arg(sf.errorString());
        return false;
    }

    if (!sf.commit()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::write: commit failed: %1").arg(sf.errorString());
        return false;
    }
    return true;
}

bool read(const QString &path, DerivedData *out, QString *errorOut)
{
    if (!out) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: null output pointer");
        return false;
    }

    QFile f(path);
    if (!f.exists()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 does not exist").arg(path);
        return false;
    }
    if (!f.open(QIODevice::ReadOnly)) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: cannot open %1: %2").arg(path).arg(f.errorString());
        return false;
    }

    const qint64 totalSize = f.size();
    if (totalSize < kHeaderSize + kCrcSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: file %1 is truncated (size %2, minimum %3)")
                                      .arg(path).arg(totalSize).arg(kHeaderSize + kCrcSize);
        return false;
    }

    // --- Header parse.
    char header[kHeaderSize];
    if (f.read(header, kHeaderSize) != kHeaderSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: header read failed: %1").arg(f.errorString());
        return false;
    }
    if (std::memcmp(header, kMagic, 4) != 0) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 has wrong magic (not a PhaseADerived file)").arg(path);
        return false;
    }
    const quint32 schema = unpackU32LE(header + 4);
    if (schema != kSchemaVersion) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 has schema_version %2 (this binary supports %3)")
                                      .arg(path).arg(schema).arg(kSchemaVersion);
        return false;
    }
    const quint32 endHeight = unpackU32LE(header + 8);
    // header + 12..16 is reserved, ignored on read.
    const quint64 totalTxCount = unpackU64LE(header + 16);
    const quint64 payloadSize = unpackU64LE(header + 24);

    const quint64 expectedEntries = quint64(endHeight) + 1u;
    const quint64 expectedPayload = expectedEntries * quint64(kEntryPayloadSize);
    if (payloadSize != expectedPayload) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 declared payload size %2 inconsistent with end_height %3 (expected %4)")
                                      .arg(path).arg(payloadSize).arg(endHeight).arg(expectedPayload);
        return false;
    }
    const qint64 expectedTotalSize = qint64(kHeaderSize) + qint64(payloadSize) + qint64(kCrcSize);
    if (totalSize != expectedTotalSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 size %2 != header+payload+CRC %3 (truncated or corrupt)")
                                      .arg(path).arg(totalSize).arg(expectedTotalSize);
        return false;
    }

    // --- Running CRC over header + payload as we read.
    static quint32 kCrcTable[256]{};
    static bool kCrcInit = false;
    if (!kCrcInit) {
        for (quint32 i = 0; i < 256; ++i) {
            quint32 c = i;
            for (int j = 0; j < 8; ++j)
                c = (c & 1u) ? (0xEDB88320u ^ (c >> 1u)) : (c >> 1u);
            kCrcTable[i] = c;
        }
        kCrcInit = true;
    }
    auto crcStep = [](quint32 c, const char *buf, size_t n) {
        for (size_t i = 0; i < n; ++i)
            c = kCrcTable[(c ^ quint8(buf[i])) & 0xFFu] ^ (c >> 8u);
        return c;
    };
    quint32 crc = 0xFFFFFFFFu;
    crc = crcStep(crc, header, kHeaderSize);

    // --- Read txNum0 array.
    std::vector<quint64> txNum0ByHeight;
    txNum0ByHeight.resize(size_t(expectedEntries));
    {
        QByteArray buf;
        buf.resize(int(expectedEntries * 8u));
        if (f.read(buf.data(), buf.size()) != buf.size()) {
            if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: txNum0 array read failed: %1").arg(f.errorString());
            return false;
        }
        crc = crcStep(crc, buf.constData(), size_t(buf.size()));
        const char *p = buf.constData();
        for (size_t i = 0; i < size_t(expectedEntries); ++i)
            txNum0ByHeight[i] = unpackU64LE(p + i * 8u);
    }
    // Sanity: txNum0ByHeight[0] must be 0 (invariant from PhaseASegmentReader).
    if (!txNum0ByHeight.empty() && txNum0ByHeight[0] != 0u) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 has non-zero txNum0ByHeight[0] (%2), corrupt")
                                      .arg(path).arg(txNum0ByHeight[0]);
        return false;
    }

    // --- Read hash array in chunks (mirrors write()).
    std::vector<QByteArray> blockHashByHeight;
    blockHashByHeight.resize(size_t(expectedEntries));
    {
        constexpr int kChunkEntries = 128 * 1024;
        QByteArray chunk;
        chunk.resize(kChunkEntries * kHashSize);
        size_t consumed = 0;
        while (consumed < expectedEntries) {
            const size_t take = std::min<size_t>(kChunkEntries, size_t(expectedEntries) - consumed);
            const qint64 want = qint64(take) * kHashSize;
            if (f.read(chunk.data(), want) != want) {
                if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: hash array read failed at entry %1: %2")
                                              .arg(consumed).arg(f.errorString());
                return false;
            }
            crc = crcStep(crc, chunk.constData(), size_t(want));
            for (size_t i = 0; i < take; ++i) {
                blockHashByHeight[consumed + i] = QByteArray(chunk.constData() + i * kHashSize, kHashSize);
            }
            consumed += take;
        }
    }

    // --- Read trailing CRC and validate.
    char crcBuf[kCrcSize];
    if (f.read(crcBuf, kCrcSize) != kCrcSize) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: trailing CRC read failed: %1").arg(f.errorString());
        return false;
    }
    const quint32 computed = crc ^ 0xFFFFFFFFu;
    const quint32 stored = unpackU32LE(crcBuf);
    if (computed != stored) {
        if (errorOut) *errorOut = QStringLiteral("PhaseADerived::read: %1 CRC mismatch (stored 0x%2, computed 0x%3)")
                                      .arg(path)
                                      .arg(stored, 8, 16, QChar('0'))
                                      .arg(computed, 8, 16, QChar('0'));
        return false;
    }

    // Silence -Wunused-function / linker: crc32Ieee is intentionally kept as a
    // reusable one-shot even though the streaming loop above uses its own table
    // directly. Harmless — pulled in if a future caller wants the whole-buffer
    // variant.
    (void)&crc32Ieee;

    out->endHeight = endHeight;
    out->totalTxCount = totalTxCount;
    out->txNum0ByHeight = std::move(txNum0ByHeight);
    out->blockHashByHeight = std::move(blockHashByHeight);
    return true;
}

} // namespace PhaseADerived
