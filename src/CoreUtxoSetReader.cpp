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
#include "CoreUtxoSetReader.h"

#include "bitcoin/pubkey.h"
#include "bitcoin/serialize.h"

#include <QString>

#include <cstring>
#include <ios>
#include <limits>
#include <stdexcept>

namespace CoreUtxoSetReader {

namespace {

// ---------------------------------------------------------------------------
// QIODevice adapter exposing the minimal Stream interface that
// bitcoin/serialize.h templates expect: void read(char*, size_t).
//
// We block until the full count is read or EOF. For FIFOs this means we
// cooperate with the writer — if the writer blocks, so do we. If the writer
// closes the pipe before delivering all bytes we've committed to read, we
// raise std::ios_base::failure (matches the exception type Core's own
// ReadCompactSize / ReadVarInt throw on short reads).
// ---------------------------------------------------------------------------
struct QIODeviceStream {
    QIODevice *dev;
    quint64 bytesRead = 0;

    void read(char *out, size_t n) {
        // QIODevice::read can return 0 transiently on a FIFO whose writer hasn't
        // produced data yet. Loop until we have what we asked for, or waitForReadyRead
        // returns false (eof / error / timeout).
        size_t got = 0;
        while (got < n) {
            const qint64 chunk = dev->read(out + got, static_cast<qint64>(n - got));
            if (chunk < 0) {
                throw std::ios_base::failure("QIODevice read error");
            }
            if (chunk == 0) {
                if (dev->atEnd()) {
                    throw std::ios_base::failure("unexpected EOF");
                }
                // Block for more data (works for QFile-backed FIFOs via select under the hood).
                if (!dev->waitForReadyRead(30'000)) {
                    throw std::ios_base::failure("read timed out waiting for data");
                }
                continue;
            }
            got += static_cast<size_t>(chunk);
        }
        bytesRead += n;
    }

    // Ignore N bytes (used when Core's decoder encounters an over-long script).
    void ignore(size_t n) {
        // Drain into a scratch buffer in chunks.
        constexpr size_t kScratch = 4096;
        char scratch[kScratch];
        while (n > 0) {
            const size_t take = std::min(n, kScratch);
            read(scratch, take);
            n -= take;
        }
    }
};

// ---------------------------------------------------------------------------
// Vendored amount decompression — direct transcription of Bitcoin Core's
// DecompressAmount in src/compressor.cpp. Kept locally so that CoreUtxoSetReader
// is self-contained and doesn't pull in the broader compressor.h machinery
// (which brings in CScript, CTxOut, etc.).
// ---------------------------------------------------------------------------
uint64_t decompressAmount(uint64_t x) {
    if (x == 0) return 0;
    x--;
    int e = static_cast<int>(x % 10);
    x /= 10;
    uint64_t n = 0;
    if (e < 9) {
        int d = static_cast<int>(x % 9) + 1;
        x /= 9;
        n = x * 10 + static_cast<uint64_t>(d);
    } else {
        n = x + 1;
    }
    while (e) {
        n *= 10;
        --e;
    }
    return n;
}

// ---------------------------------------------------------------------------
// Vendored script decompression logic. Transcribed from Bitcoin Core's
// CompressScript / DecompressScript / GetSpecialScriptSize in src/compressor.cpp
// and the ScriptCompression::Unser formatter in src/compressor.h.
//
// We return the raw scriptPubKey bytes as a QByteArray, which is directly usable
// by Fulcrum's BTC::HashXFromByteView for hashX computation.
// ---------------------------------------------------------------------------

// Script opcodes referenced below. Hard-coded to avoid pulling in bitcoin/script.h.
constexpr uint8_t kOpDup         = 0x76;
constexpr uint8_t kOpHash160     = 0xa9;
constexpr uint8_t kOpEqualVerify = 0x88;
constexpr uint8_t kOpCheckSig    = 0xac;
constexpr uint8_t kOpEqual       = 0x87;
constexpr uint8_t kOpReturn      = 0x6a;

// Number of special-script discriminator values (0..5 in Core right now).
constexpr unsigned int kNumSpecialScripts = 6;

unsigned int getSpecialScriptSize(unsigned int nSize) {
    if (nSize == 0 || nSize == 1) return 20;   // P2PKH / P2SH: 20-byte hash160
    if (nSize >= 2 && nSize <= 5) return 32;   // P2PK compressed/uncompressed: 32-byte x coordinate
    return 0;
}

// Reconstruct full scriptPubKey bytes from the compressed form.
// Returns empty QByteArray on decompression failure (e.g. invalid EC point for 0x04/0x05 branch).
QByteArray decompressSpecialScript(unsigned int nSize, const QByteArray &in) {
    QByteArray out;
    switch (nSize) {
    case 0x00: {
        // P2PKH: OP_DUP OP_HASH160 <20-byte-push> <hash> OP_EQUALVERIFY OP_CHECKSIG
        if (in.size() != 20) return {};
        out.resize(25);
        out[0] = static_cast<char>(kOpDup);
        out[1] = static_cast<char>(kOpHash160);
        out[2] = 20;
        std::memcpy(out.data() + 3, in.constData(), 20);
        out[23] = static_cast<char>(kOpEqualVerify);
        out[24] = static_cast<char>(kOpCheckSig);
        return out;
    }
    case 0x01: {
        // P2SH: OP_HASH160 <20-byte-push> <hash> OP_EQUAL
        if (in.size() != 20) return {};
        out.resize(23);
        out[0] = static_cast<char>(kOpHash160);
        out[1] = 20;
        std::memcpy(out.data() + 2, in.constData(), 20);
        out[22] = static_cast<char>(kOpEqual);
        return out;
    }
    case 0x02:
    case 0x03: {
        // P2PK, compressed: <33-byte-push: 0x02|0x03 + x> OP_CHECKSIG
        if (in.size() != 32) return {};
        out.resize(35);
        out[0] = 33;
        out[1] = static_cast<char>(nSize);
        std::memcpy(out.data() + 2, in.constData(), 32);
        out[34] = static_cast<char>(kOpCheckSig);
        return out;
    }
    case 0x04:
    case 0x05: {
        // P2PK, uncompressed: reconstruct full 65-byte pubkey from compressed form.
        // Input is 32 bytes of X coordinate; we synthesize a 33-byte compressed pubkey
        // with the oddness bit derived from (nSize - 2) and then decompress via secp256k1.
        if (in.size() != 32) return {};
        uint8_t vch[33] = {};
        vch[0] = static_cast<uint8_t>(nSize - 2);  // yields 0x02 or 0x03
        std::memcpy(&vch[1], in.constData(), 32);
        bitcoin::CPubKey pubkey(vch, vch + 33);
        if (!pubkey.Decompress()) return {};  // invalid EC point
        if (pubkey.size() != 65) return {};
        out.resize(67);
        out[0] = 65;
        std::memcpy(out.data() + 1, pubkey.data(), 65);
        out[66] = static_cast<char>(kOpCheckSig);
        return out;
    }
    }
    return {};
}

// Read one coin's (amount, scriptPubKey) from the stream using Core's TxOutCompression encoding.
// Mutates *amount and *script. Throws std::ios_base::failure on parse errors / short reads.
void readCoinOutput(QIODeviceStream &s, int64_t *amount, QByteArray *script) {
    // Amount (compressed, VARINT-encoded).
    const uint64_t compressed = bitcoin::ReadVarInt<QIODeviceStream, bitcoin::VarIntMode::DEFAULT, uint64_t>(s);
    const uint64_t decompressed = decompressAmount(compressed);
    // Core's compressor is undefined for amounts > MAX_MONEY (21,000,000 BTC = 2.1e15 sat).
    // We don't enforce it here — the bulk-loader rejects pathological values.
    if (decompressed > static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        throw std::ios_base::failure("decompressed amount overflows int64");
    }
    *amount = static_cast<int64_t>(decompressed);

    // Script size discriminator (VARINT). Values < kNumSpecialScripts (6) are special
    // compressed forms; values >= kNumSpecialScripts are raw scripts with length (nSize - kNumSpecialScripts).
    const uint32_t nSize = bitcoin::ReadVarInt<QIODeviceStream, bitcoin::VarIntMode::DEFAULT, uint32_t>(s);

    if (nSize < kNumSpecialScripts) {
        const unsigned int specialLen = getSpecialScriptSize(nSize);
        if (specialLen == 0) {
            throw std::ios_base::failure("unknown special script discriminator");
        }
        QByteArray raw(static_cast<int>(specialLen), Qt::Uninitialized);
        s.read(raw.data(), specialLen);
        QByteArray decompressed = decompressSpecialScript(nSize, raw);
        if (decompressed.isEmpty()) {
            throw std::ios_base::failure("failed to decompress special scriptPubKey");
        }
        *script = std::move(decompressed);
        return;
    }

    // Raw script: read (nSize - 6) bytes. If over-length, match Core's behavior: replace with
    // a single-byte OP_RETURN and skip the on-wire payload (keeps hashX deterministic vs Core).
    const uint64_t scriptLen = static_cast<uint64_t>(nSize) - kNumSpecialScripts;
    if (scriptLen > kMaxScriptSize) {
        QByteArray opReturn(1, static_cast<char>(kOpReturn));
        s.ignore(scriptLen);
        *script = std::move(opReturn);
        return;
    }
    QByteArray raw(static_cast<int>(scriptLen), Qt::Uninitialized);
    if (scriptLen > 0) {
        s.read(raw.data(), scriptLen);
    }
    *script = std::move(raw);
}

} // anonymous namespace

// ---------------------------------------------------------------------------
// Reader implementation
// ---------------------------------------------------------------------------

struct Reader::Impl {
    QIODeviceStream stream;
    Header header;
    bool headerRead = false;
    // Within-group state. The dump groups coins by txid; each group begins with the txid
    // and a count, then that many (outN, coin) records follow.
    QByteArray currentTxid;         // 32 bytes when remainingInGroup > 0
    uint64_t   remainingInGroup = 0;
    uint64_t   entriesReadCount = 0;
};

Reader::Reader(QIODevice *src) : p(std::make_unique<Impl>()) {
    p->stream.dev = src;
}

Reader::~Reader() = default;

bool Reader::readHeader(Header *out, QString *errorOut) {
    if (!p->stream.dev) {
        if (errorOut) *errorOut = QStringLiteral("no source device");
        return false;
    }
    if (p->headerRead) {
        if (errorOut) *errorOut = QStringLiteral("readHeader called more than once");
        return false;
    }

    try {
        // Magic (5 bytes).
        uint8_t magic[kMagic.size()];
        p->stream.read(reinterpret_cast<char*>(magic), kMagic.size());
        if (std::memcmp(magic, kMagic.data(), kMagic.size()) != 0) {
            if (errorOut) *errorOut = QStringLiteral("bad magic (not a Bitcoin Core dumptxoutset file)");
            return false;
        }

        // Version (LE u16).
        uint16_t version = bitcoin::ser_readdata16<QIODeviceStream>(p->stream);
        if (version != kSupportedVersion) {
            if (errorOut) *errorOut = QStringLiteral("unsupported snapshot version: %1 (expected %2)")
                                          .arg(version).arg(kSupportedVersion);
            return false;
        }

        // Network magic (4 bytes, raw).
        std::array<uint8_t, 4> netMagic{};
        p->stream.read(reinterpret_cast<char*>(netMagic.data()), 4);

        // Base block hash (32 bytes, internal order).
        QByteArray blockHash(kHashLen, Qt::Uninitialized);
        p->stream.read(blockHash.data(), kHashLen);

        // Coins count (LE u64).
        uint64_t coinsCount = bitcoin::ser_readdata64<QIODeviceStream>(p->stream);

        p->header.version = version;
        p->header.networkMagic = netMagic;
        p->header.baseBlockHash = std::move(blockHash);
        p->header.coinsCount = coinsCount;
        p->headerRead = true;

        if (out) *out = p->header;
        return true;
    } catch (const std::ios_base::failure &e) {
        if (errorOut) *errorOut = QStringLiteral("header I/O error: %1").arg(QString::fromUtf8(e.what()));
        return false;
    } catch (const std::exception &e) {
        if (errorOut) *errorOut = QStringLiteral("header parse error: %1").arg(QString::fromUtf8(e.what()));
        return false;
    }
}

int Reader::nextEntry(Entry *out, QString *errorOut) {
    if (!p->headerRead) {
        if (errorOut) *errorOut = QStringLiteral("nextEntry called before successful readHeader");
        return -1;
    }
    if (p->entriesReadCount >= p->header.coinsCount) {
        return 0; // EOF (exactly coinsCount consumed)
    }
    if (!out) {
        if (errorOut) *errorOut = QStringLiteral("nextEntry called with null out pointer");
        return -1;
    }

    try {
        // Advance to the next group if we've exhausted the current one.
        if (p->remainingInGroup == 0) {
            QByteArray txid(kHashLen, Qt::Uninitialized);
            p->stream.read(txid.data(), kHashLen);
            const uint64_t groupSize = bitcoin::ReadCompactSize<QIODeviceStream>(p->stream, /*range_check=*/true);
            if (groupSize == 0) {
                if (errorOut) *errorOut = QStringLiteral("malformed snapshot: txid group with zero coins");
                return -1;
            }
            // Core's dumptxoutset writes uint256 txids in "internal" byte order (byte[0] is the
            // least-significant byte of the display hex). Fulcrum's TxHash / utxoset CF / txhash2txnum
            // all use "display" byte order (cf. BTC::Hash2ByteArrayRev in the traditional addBlock
            // path). Reverse here so fast-sync-produced keys collide with the traditional path's
            // keys — otherwise tip-catch-up after PHASE_C_READY will fail every UTXO lookup.
            std::reverse(txid.begin(), txid.end());
            p->currentTxid = std::move(txid);
            p->remainingInGroup = groupSize;
        }

        // Output index (CompactSize).
        const uint64_t outN = bitcoin::ReadCompactSize<QIODeviceStream>(p->stream, /*range_check=*/true);
        if (outN > std::numeric_limits<uint32_t>::max()) {
            if (errorOut) *errorOut = QStringLiteral("output index exceeds uint32 range");
            return -1;
        }

        // Coin code: (nHeight << 1) | coinbase_flag
        const uint32_t code = bitcoin::ReadVarInt<QIODeviceStream, bitcoin::VarIntMode::DEFAULT, uint32_t>(p->stream);
        const uint32_t height = code >> 1;
        const bool coinbase = (code & 1u) != 0;

        int64_t amount = 0;
        QByteArray script;
        readCoinOutput(p->stream, &amount, &script);

        out->txHash = p->currentTxid;
        out->outN = static_cast<uint32_t>(outN);
        out->blockHeight = height;
        out->coinbase = coinbase;
        out->amount = amount;
        out->scriptPubKey = std::move(script);

        --p->remainingInGroup;
        ++p->entriesReadCount;
        return 1;
    } catch (const std::ios_base::failure &e) {
        if (errorOut) *errorOut = QStringLiteral("entry I/O error at entry %1: %2")
                                      .arg(p->entriesReadCount).arg(QString::fromUtf8(e.what()));
        return -1;
    } catch (const std::exception &e) {
        if (errorOut) *errorOut = QStringLiteral("entry parse error at entry %1: %2")
                                      .arg(p->entriesReadCount).arg(QString::fromUtf8(e.what()));
        return -1;
    }
}

uint64_t Reader::entriesRead() const noexcept {
    return p->entriesReadCount;
}

uint64_t Reader::coinsCount() const noexcept {
    return p->headerRead ? p->header.coinsCount : 0u;
}

} // namespace CoreUtxoSetReader
