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
#include "FulcrumSnapshot.h"

#include <QByteArray>
#include <QIODevice>
#include <QString>

#include <algorithm>
#include <array>
#include <cstring>

namespace FulcrumSnapshot {

namespace {

// -----------------------------------------------------------------------------
// CRC-32 (IEEE 802.3 polynomial 0xEDB88320), standard little-endian reflected
// implementation. Compatible with Python's binascii.crc32, Go's crc32.IEEE,
// and most other "CRC-32" implementations (gzip/zlib/PNG etc.).
//
// We roll our own to avoid dragging in zlib for this single use-case, and to
// keep the CRC computation isomorphic to the write-side computation (which
// may run in environments where byte-for-byte parity matters more than
// absolute speed).
// -----------------------------------------------------------------------------

class Crc32 {
public:
    Crc32() noexcept { reset(); }

    void reset() noexcept { state = 0xffffffffu; }

    void update(const char *data, std::size_t n) noexcept {
        const std::uint8_t *p = reinterpret_cast<const std::uint8_t *>(data);
        std::uint32_t s = state;
        while (n-- > 0) {
            s = table()[(s ^ *p++) & 0xffu] ^ (s >> 8);
        }
        state = s;
    }

    std::uint32_t final() const noexcept { return state ^ 0xffffffffu; }

private:
    std::uint32_t state;

    static const std::array<std::uint32_t, 256> & table() {
        static const std::array<std::uint32_t, 256> t = [] {
            std::array<std::uint32_t, 256> out{};
            for (std::uint32_t i = 0; i < 256u; ++i) {
                std::uint32_t c = i;
                for (int k = 0; k < 8; ++k) {
                    c = (c & 1u) ? (0xedb88320u ^ (c >> 1)) : (c >> 1);
                }
                out[i] = c;
            }
            return out;
        }();
        return t;
    }
};

// Little-endian encoders/decoders for fixed-width integers. We prefer these
// over memcpy of a native-endianness value because the on-disk format is
// strictly defined regardless of host architecture.

inline void encU32LE(char dst[4], std::uint32_t v) noexcept {
    dst[0] = static_cast<char>(v & 0xffu);
    dst[1] = static_cast<char>((v >> 8) & 0xffu);
    dst[2] = static_cast<char>((v >> 16) & 0xffu);
    dst[3] = static_cast<char>((v >> 24) & 0xffu);
}

inline void encU64LE(char dst[8], std::uint64_t v) noexcept {
    for (int i = 0; i < 8; ++i) dst[i] = static_cast<char>((v >> (8 * i)) & 0xffu);
}

inline void encI64LE(char dst[8], std::int64_t v) noexcept {
    encU64LE(dst, static_cast<std::uint64_t>(v));
}

inline std::uint32_t decU32LE(const char src[4]) noexcept {
    const std::uint8_t *p = reinterpret_cast<const std::uint8_t *>(src);
    return   std::uint32_t(p[0])
          | (std::uint32_t(p[1]) <<  8)
          | (std::uint32_t(p[2]) << 16)
          | (std::uint32_t(p[3]) << 24);
}

inline std::uint64_t decU64LE(const char src[8]) noexcept {
    const std::uint8_t *p = reinterpret_cast<const std::uint8_t *>(src);
    std::uint64_t v = 0;
    for (int i = 0; i < 8; ++i) v |= std::uint64_t(p[i]) << (8 * i);
    return v;
}

inline std::int64_t decI64LE(const char src[8]) noexcept {
    return static_cast<std::int64_t>(decU64LE(src));
}

// readFull: read exactly n bytes from `dev` into `out`, reporting short reads
// as errors rather than silent truncation. Returns false on I/O failure or EOF
// before n bytes are consumed.
inline bool readFull(QIODevice *dev, char *out, qint64 n, QString *err) {
    qint64 got = 0;
    while (got < n) {
        const qint64 r = dev->read(out + got, n - got);
        if (r < 0) {
            if (err) *err = QStringLiteral("I/O error while reading snapshot: %1").arg(dev->errorString());
            return false;
        }
        if (r == 0) {
            if (err) *err = QStringLiteral("Unexpected end of file after %1 bytes (wanted %2)").arg(got).arg(n);
            return false;
        }
        got += r;
    }
    return true;
}

// writeFull: inverse of readFull.
inline bool writeFull(QIODevice *dev, const char *in, qint64 n, QString *err) {
    qint64 sent = 0;
    while (sent < n) {
        const qint64 w = dev->write(in + sent, n - sent);
        if (w < 0) {
            if (err) *err = QStringLiteral("I/O error while writing snapshot: %1").arg(dev->errorString());
            return false;
        }
        if (w == 0) {
            if (err) *err = QStringLiteral("Write returned 0 bytes at offset %1").arg(sent);
            return false;
        }
        sent += w;
    }
    return true;
}

} // namespace

// -----------------------------------------------------------------------------
// Reader::Impl
// -----------------------------------------------------------------------------

struct Reader::Impl {
    QIODevice *dev = nullptr;
    Crc32 crc; // covers header + all entries; excludes the CRC footer itself
};

Reader::Reader(QIODevice *dev) noexcept : m_impl(std::make_unique<Impl>()) {
    m_impl->dev = dev;
}

Reader::~Reader() = default;

bool Reader::readHeader(Header *out, QString *err) {
    if (!m_impl || !m_impl->dev) {
        if (err) *err = QStringLiteral("Reader has no attached device");
        m_hasError = true;
        return false;
    }
    if (m_headerRead) {
        if (err) *err = QStringLiteral("Header already read");
        m_hasError = true;
        return false;
    }

    // Header layout:
    //   magic(4) + version(1) + flags(1) + reserved(2) + blockHash(32)
    //   + blockHeight(4) + utxoCount(8) = 52 bytes
    std::array<char, kHeaderSize> buf{};
    if (!readFull(m_impl->dev, buf.data(), static_cast<qint64>(buf.size()), err)) {
        m_hasError = true;
        return false;
    }

    // Validate magic.
    if (std::memcmp(buf.data(), kMagic, kMagicLen) != 0) {
        if (err) *err = QStringLiteral("Bad snapshot magic (expected 'FSSS')");
        m_hasError = true;
        return false;
    }

    const std::uint8_t version = static_cast<std::uint8_t>(buf[kMagicLen]);
    if (version != kFormatVersion) {
        if (err) *err = QStringLiteral("Unsupported snapshot version: %1 (expected %2)")
                            .arg(version).arg(kFormatVersion);
        m_hasError = true;
        return false;
    }

    const std::uint8_t flags = static_cast<std::uint8_t>(buf[kMagicLen + 1]);
    // reserved[2] at buf[kMagicLen + 2..kMagicLen + 3] — ignored on read, enforced-zero on write

    QByteArray blockHash(kHashLen, Qt::Uninitialized);
    std::memcpy(blockHash.data(), buf.data() + kMagicLen + 4, kHashLen);

    const std::uint32_t blockHeight = decU32LE(buf.data() + kMagicLen + 4 + kHashLen);
    const std::uint64_t utxoCount = decU64LE(buf.data() + kMagicLen + 4 + kHashLen + 4);

    // Fold header bytes into the running CRC so the footer can be validated.
    m_impl->crc.update(buf.data(), buf.size());

    out->version = version;
    out->flags = flags;
    out->blockHash = std::move(blockHash);
    out->blockHeight = blockHeight;
    out->utxoCount = utxoCount;

    m_header = *out;
    m_headerRead = true;
    return true;
}

bool Reader::nextEntry(Entry *out, QString *err) {
    if (!m_headerRead) {
        if (err) *err = QStringLiteral("nextEntry called before readHeader");
        m_hasError = true;
        return false;
    }
    if (m_entriesRead >= m_header.utxoCount) {
        // EOF of entry stream; caller should now invoke verifyFooter.
        return false;
    }

    // Fixed-size prefix before the variable-length script payload:
    //   txHash(32) + outN(4) + amount(8) + height(4) + scriptLen(4) = 52 bytes
    constexpr std::size_t kEntryPrefix = kHashLen + 4 + 8 + 4 + 4;
    std::array<char, kEntryPrefix> prefix{};
    if (!readFull(m_impl->dev, prefix.data(), static_cast<qint64>(prefix.size()), err)) {
        m_hasError = true;
        return false;
    }

    QByteArray txHash(kHashLen, Qt::Uninitialized);
    std::memcpy(txHash.data(), prefix.data(), kHashLen);

    const std::uint32_t outN    = decU32LE(prefix.data() + kHashLen);
    const std::int64_t amount   = decI64LE(prefix.data() + kHashLen + 4);
    const std::uint32_t heightF = decU32LE(prefix.data() + kHashLen + 4 + 8);
    const std::uint32_t scrLen  = decU32LE(prefix.data() + kHashLen + 4 + 8 + 4);

    if (scrLen > kMaxScriptLen) {
        if (err) *err = QStringLiteral("Entry script length %1 exceeds maximum %2").arg(scrLen).arg(kMaxScriptLen);
        m_hasError = true;
        return false;
    }

    QByteArray script(static_cast<int>(scrLen), Qt::Uninitialized);
    if (scrLen > 0) {
        if (!readFull(m_impl->dev, script.data(), static_cast<qint64>(scrLen), err)) {
            m_hasError = true;
            return false;
        }
    }

    // Fold entry bytes (prefix + script) into running CRC.
    m_impl->crc.update(prefix.data(), prefix.size());
    if (scrLen > 0) m_impl->crc.update(script.constData(), scrLen);

    out->txHash = std::move(txHash);
    out->outN = outN;
    out->amount = amount;
    out->height = heightF & kHeightMask;
    out->isCoinbase = (heightF & kCoinbaseFlagBit) != 0;
    out->scriptPubKey = std::move(script);

    ++m_entriesRead;
    return true;
}

bool Reader::verifyFooter(QString *err) {
    if (!m_headerRead) {
        if (err) *err = QStringLiteral("verifyFooter called before readHeader");
        m_hasError = true;
        return false;
    }
    if (m_entriesRead != m_header.utxoCount) {
        if (err) *err = QStringLiteral("verifyFooter called with %1 of %2 entries read")
                            .arg(m_entriesRead).arg(m_header.utxoCount);
        m_hasError = true;
        return false;
    }

    std::array<char, kFooterSize> foot{};
    if (!readFull(m_impl->dev, foot.data(), static_cast<qint64>(foot.size()), err)) {
        m_hasError = true;
        return false;
    }

    // Confirm we have actually hit EOF — extra trailing data indicates a
    // malformed snapshot (e.g. append-only corruption). This is inexpensive:
    // QIODevice::atEnd() does not move the cursor.
    if (!m_impl->dev->atEnd()) {
        if (err) *err = QStringLiteral("Trailing bytes after snapshot footer");
        m_hasError = true;
        return false;
    }

    const std::uint32_t stored = decU32LE(foot.data());
    const std::uint32_t computed = m_impl->crc.final();
    if (stored != computed) {
        if (err) *err = QStringLiteral("Snapshot CRC mismatch (stored=0x%1, computed=0x%2)")
                            .arg(stored, 8, 16, QChar('0')).arg(computed, 8, 16, QChar('0'));
        m_hasError = true;
        return false;
    }
    return true;
}

// -----------------------------------------------------------------------------
// Writer::Impl
// -----------------------------------------------------------------------------

struct Writer::Impl {
    QIODevice *dev = nullptr;
    Crc32 crc;
};

Writer::Writer(QIODevice *dev) noexcept : m_impl(std::make_unique<Impl>()) {
    m_impl->dev = dev;
}

Writer::~Writer() = default;

bool Writer::writeHeader(const Header &hdr, QString *err) {
    if (!m_impl || !m_impl->dev) {
        if (err) *err = QStringLiteral("Writer has no attached device");
        return false;
    }
    if (m_headerWritten) {
        if (err) *err = QStringLiteral("Header already written");
        return false;
    }
    if (hdr.blockHash.size() != static_cast<int>(kHashLen)) {
        if (err) *err = QStringLiteral("Header.blockHash must be exactly %1 bytes").arg(kHashLen);
        return false;
    }

    std::array<char, kHeaderSize> buf{};
    std::memcpy(buf.data(), kMagic, kMagicLen);
    buf[kMagicLen] = static_cast<char>(kFormatVersion);
    buf[kMagicLen + 1] = static_cast<char>(hdr.flags);
    buf[kMagicLen + 2] = 0;
    buf[kMagicLen + 3] = 0;
    std::memcpy(buf.data() + kMagicLen + 4, hdr.blockHash.constData(), kHashLen);
    encU32LE(buf.data() + kMagicLen + 4 + kHashLen, hdr.blockHeight);
    encU64LE(buf.data() + kMagicLen + 4 + kHashLen + 4, hdr.utxoCount);

    if (!writeFull(m_impl->dev, buf.data(), static_cast<qint64>(buf.size()), err))
        return false;

    m_impl->crc.update(buf.data(), buf.size());
    m_bytesWritten += buf.size();
    m_entriesDeclared = hdr.utxoCount;
    m_headerWritten = true;
    return true;
}

bool Writer::writeEntry(const Entry &entry, QString *err) {
    if (!m_headerWritten) {
        if (err) *err = QStringLiteral("writeEntry called before writeHeader");
        return false;
    }
    if (m_finalized) {
        if (err) *err = QStringLiteral("Writer already finalized");
        return false;
    }
    if (entry.txHash.size() != static_cast<int>(kHashLen)) {
        if (err) *err = QStringLiteral("Entry.txHash must be exactly %1 bytes").arg(kHashLen);
        return false;
    }
    if (entry.scriptPubKey.size() < 0 || static_cast<std::uint64_t>(entry.scriptPubKey.size()) > kMaxScriptLen) {
        if (err) *err = QStringLiteral("Entry.scriptPubKey size %1 exceeds maximum %2")
                            .arg(entry.scriptPubKey.size()).arg(kMaxScriptLen);
        return false;
    }
    if (m_entriesWritten >= m_entriesDeclared) {
        if (err) *err = QStringLiteral("Attempted to write entry beyond declared utxoCount (%1)")
                            .arg(m_entriesDeclared);
        return false;
    }

    // Fold isCoinbase into the height field's high bit.
    const std::uint32_t heightF = (entry.height & kHeightMask)
                                | (entry.isCoinbase ? kCoinbaseFlagBit : 0u);

    constexpr std::size_t kEntryPrefix = kHashLen + 4 + 8 + 4 + 4;
    std::array<char, kEntryPrefix> prefix{};
    std::memcpy(prefix.data(), entry.txHash.constData(), kHashLen);
    encU32LE(prefix.data() + kHashLen, entry.outN);
    encI64LE(prefix.data() + kHashLen + 4, entry.amount);
    encU32LE(prefix.data() + kHashLen + 4 + 8, heightF);
    encU32LE(prefix.data() + kHashLen + 4 + 8 + 4, static_cast<std::uint32_t>(entry.scriptPubKey.size()));

    if (!writeFull(m_impl->dev, prefix.data(), static_cast<qint64>(prefix.size()), err))
        return false;
    m_impl->crc.update(prefix.data(), prefix.size());
    m_bytesWritten += prefix.size();

    if (!entry.scriptPubKey.isEmpty()) {
        if (!writeFull(m_impl->dev, entry.scriptPubKey.constData(),
                       static_cast<qint64>(entry.scriptPubKey.size()), err))
            return false;
        m_impl->crc.update(entry.scriptPubKey.constData(), entry.scriptPubKey.size());
        m_bytesWritten += entry.scriptPubKey.size();
    }

    ++m_entriesWritten;
    return true;
}

bool Writer::finalize(QString *err) {
    if (!m_headerWritten) {
        if (err) *err = QStringLiteral("finalize called before writeHeader");
        return false;
    }
    if (m_finalized) {
        if (err) *err = QStringLiteral("Writer already finalized");
        return false;
    }
    if (m_entriesWritten != m_entriesDeclared) {
        if (err) *err = QStringLiteral("finalize called with %1 of %2 declared entries written")
                            .arg(m_entriesWritten).arg(m_entriesDeclared);
        return false;
    }

    std::array<char, kFooterSize> foot{};
    encU32LE(foot.data(), m_impl->crc.final());
    if (!writeFull(m_impl->dev, foot.data(), static_cast<qint64>(foot.size()), err))
        return false;
    m_bytesWritten += foot.size();

    m_finalized = true;
    return true;
}

} // namespace FulcrumSnapshot
