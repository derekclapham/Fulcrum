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
#include <QIODevice>

#include <array>
#include <cstdint>
#include <memory>

/// Streaming parser for Bitcoin Core's native `dumptxoutset` snapshot format (v2).
///
/// This is the binary format produced by Bitcoin Core's `dumptxoutset` RPC (see
/// bitcoin/src/rpc/blockchain.cpp `WriteUTXOSnapshot` and bitcoin/src/node/utxo_snapshot.h
/// `SnapshotMetadata` for the authoritative definition).
///
/// Format overview:
///   Header (fixed, 51 bytes):
///     5  bytes  magic "utxo\xff"
///     2  bytes  version (little-endian uint16, must be 2)
///     4  bytes  network magic (pchMessageStart, e.g. f9 be b4 d9 = mainnet)
///    32  bytes  base block hash (internal byte order — reverse of displayed hex)
///     8  bytes  total coins count (little-endian uint64)
///
///   Body (repeating groups, sorted by txid ascending):
///     32 bytes  txid (internal byte order)
///     CompactSize count_of_coins_for_this_txid
///     for each coin in group:
///       CompactSize output index n
///       VARINT    code = (height << 1) | coinbase_flag
///       VARINT    compressed amount (decompressed via DecompressAmount)
///       VARINT    nSize  (script compression discriminator)
///       if nSize <  6 : read GetSpecialScriptSize(nSize) bytes; DecompressScript reconstructs full script
///       if nSize >= 6 : read (nSize - 6) raw script bytes
///
/// The format carries no integrity checksum. Truncation or bit-flips may go undetected until
/// they corrupt a VARINT in a way that parse happens to reject. Operators who want defense
/// against corruption should validate via a separate hash / file-size check before invoking
/// this reader.
namespace CoreUtxoSetReader {

/// Magic bytes at byte offset 0 in a valid dumptxoutset file: 'u' 't' 'x' 'o' 0xff
inline constexpr std::array<uint8_t, 5> kMagic{'u', 't', 'x', 'o', 0xff};

/// The only version this reader understands. Bitcoin Core bumped from v1 → v2 in the
/// assumeutxo series; v1 files from older Bitcoin Core versions are NOT accepted.
inline constexpr uint16_t kSupportedVersion = 2;

/// Fixed 32-byte hash length used by Bitcoin (block hash, txid).
inline constexpr int kHashLen = 32;

/// Upper cap on a single decompressed scriptPubKey's length, matching Bitcoin Core's
/// MAX_SCRIPT_SIZE. Scripts longer than this collapse to OP_RETURN during decode
/// (matches Core's behavior in TxOutCompression::Unser).
inline constexpr size_t kMaxScriptSize = 10000u;

/// Known network magic byte sequences (pchMessageStart). Bitcoin Core writes one of
/// these in the snapshot header. Callers can compare the parsed Header::networkMagic
/// against these constants to tell operators which chain the snapshot is for.
namespace NetworkMagic {
    inline constexpr std::array<uint8_t, 4> Mainnet  {0xf9, 0xbe, 0xb4, 0xd9};
    inline constexpr std::array<uint8_t, 4> Testnet3 {0x0b, 0x11, 0x09, 0x07};
    inline constexpr std::array<uint8_t, 4> Testnet4 {0x1c, 0x16, 0x3f, 0x28};
    inline constexpr std::array<uint8_t, 4> Signet   {0x0a, 0x03, 0xcf, 0x40};
    inline constexpr std::array<uint8_t, 4> Regtest  {0xfa, 0xbf, 0xb5, 0xda};
} // namespace NetworkMagic

struct Header {
    uint16_t version = 0;
    std::array<uint8_t, 4> networkMagic{};
    /// 32 bytes, internal byte order (reverse of displayed hex).
    QByteArray baseBlockHash;
    /// Total number of coin entries following the header.
    uint64_t coinsCount = 0;
};

struct Entry {
    /// 32 bytes (internal byte order). Matches the txHash layout Fulcrum uses internally.
    QByteArray txHash;
    uint32_t outN = 0;
    /// Height of the block that created this output.
    uint32_t blockHeight = 0;
    bool coinbase = false;
    /// Satoshis (already decompressed from Bitcoin Core's compressed amount encoding).
    int64_t amount = 0;
    /// Full raw scriptPubKey bytes (already decompressed). For "special" scripts that Core
    /// compresses (P2PKH, P2SH, P2PK), this is the reconstructed canonical script.
    QByteArray scriptPubKey;
};

class Reader {
public:
    explicit Reader(QIODevice *src);
    ~Reader();

    Reader(const Reader&) = delete;
    Reader& operator=(const Reader&) = delete;

    /// Read and validate the snapshot header. Must be called exactly once before any
    /// nextEntry() call. Returns false on bad magic, unsupported version, truncation,
    /// or I/O error; *errorOut (if non-null) is populated with a human-readable reason.
    bool readHeader(Header *out, QString *errorOut);

    /// Pull the next coin entry from the stream.
    ///    1  = populated *out
    ///    0  = end of stream (exactly coinsCount entries have been consumed)
    ///   -1  = error; *errorOut populated
    /// Must not be called before readHeader() succeeds.
    int nextEntry(Entry *out, QString *errorOut);

    /// Running count of entries successfully returned by nextEntry().
    uint64_t entriesRead() const noexcept;

    /// Total entries declared by the header (0 until readHeader() succeeds).
    uint64_t coinsCount() const noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> p;
};

} // namespace CoreUtxoSetReader
