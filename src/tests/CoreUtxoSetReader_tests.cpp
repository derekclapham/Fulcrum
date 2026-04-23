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

#include "Tests.h"

#include <QBuffer>
#include <QByteArray>

#include <array>
#include <cstdint>
#include <cstring>
#include <utility>
#include <vector>

namespace {

// ---------------------------------------------------------------------------
// Test-only encoder for Bitcoin Core's dumptxoutset format. We deliberately
// write the wire format by hand (rather than calling through any shared helper
// the reader uses) so that if the reader ever silently diverges from the on-
// wire specification, these tests will catch it end-to-end.
// ---------------------------------------------------------------------------

void appendU16LE(QByteArray &buf, uint16_t v) {
    buf.append(static_cast<char>(v & 0xff));
    buf.append(static_cast<char>((v >> 8) & 0xff));
}

void appendU64LE(QByteArray &buf, uint64_t v) {
    for (int i = 0; i < 8; ++i) {
        buf.append(static_cast<char>((v >> (8 * i)) & 0xff));
    }
}

void appendCompactSize(QByteArray &buf, uint64_t n) {
    if (n < 253) {
        buf.append(static_cast<char>(n));
    } else if (n <= 0xffffu) {
        buf.append(static_cast<char>(253));
        appendU16LE(buf, static_cast<uint16_t>(n));
    } else if (n <= 0xffffffffu) {
        buf.append(static_cast<char>(254));
        for (int i = 0; i < 4; ++i) buf.append(static_cast<char>((n >> (8 * i)) & 0xff));
    } else {
        buf.append(static_cast<char>(255));
        appendU64LE(buf, n);
    }
}

// Bitcoin Core's VARINT encoding: 7-bit payload per byte, MSB set on all but last,
// with a subtraction trick on intermediate bytes to make the encoding bijective.
void appendVarInt(QByteArray &buf, uint64_t n) {
    uint8_t tmp[16];
    int len = 0;
    while (true) {
        tmp[len] = static_cast<uint8_t>((n & 0x7f) | (len ? 0x80 : 0x00));
        if (len) tmp[len]++;
        if (n <= 0x7f) break;
        n = (n >> 7) - 1;
        ++len;
    }
    do {
        buf.append(static_cast<char>(tmp[len]));
    } while (len--);
}

// Direct copy of Bitcoin Core's CompressAmount. Verified correct by inverse round-trip
// against the reader's decompressAmount — see amount_compression_round_trip test.
uint64_t compressAmount(uint64_t n) {
    if (n == 0) return 0;
    int e = 0;
    while (((n % 10) == 0) && e < 9) {
        n /= 10;
        e++;
    }
    if (e < 9) {
        int d = static_cast<int>(n % 10);
        n /= 10;
        return 1 + (n * 9 + static_cast<uint64_t>(d) - 1) * 10 + static_cast<uint64_t>(e);
    }
    return 1 + (n - 1) * 10 + 9;
}

QByteArray makeHeader(QByteArray baseHash, uint64_t coinsCount,
                      std::array<uint8_t, 4> netMagic = CoreUtxoSetReader::NetworkMagic::Mainnet,
                      uint16_t versionOverride = CoreUtxoSetReader::kSupportedVersion,
                      bool validMagic = true) {
    QByteArray h;
    if (validMagic) {
        h.append(reinterpret_cast<const char*>(CoreUtxoSetReader::kMagic.data()),
                 static_cast<int>(CoreUtxoSetReader::kMagic.size()));
    } else {
        const char bogus[5] = {'f', 'a', 'k', 'e', 0x00};
        h.append(bogus, 5);
    }
    appendU16LE(h, versionOverride);
    h.append(reinterpret_cast<const char*>(netMagic.data()), 4);
    h.append(baseHash);
    appendU64LE(h, coinsCount);
    return h;
}

// Append one full coin record (code + amount + script discriminator + script bytes).
// If specialDiscriminator is in [0, 5], the script is treated as "special" and scriptBytes
// must be the pre-compressed form (20 bytes for 0/1; 32 for 2..5).
// Otherwise scriptBytes is the raw scriptPubKey and nSize is encoded as size + 6.
void appendCoin(QByteArray &buf, uint32_t outN, uint32_t height, bool coinbase,
                uint64_t satoshis, int specialDiscriminator, QByteArray scriptBytes) {
    appendCompactSize(buf, outN);
    const uint32_t code = (height << 1) | (coinbase ? 1u : 0u);
    appendVarInt(buf, code);
    appendVarInt(buf, compressAmount(satoshis));
    if (specialDiscriminator >= 0 && specialDiscriminator <= 5) {
        appendVarInt(buf, static_cast<uint64_t>(specialDiscriminator));
        buf.append(scriptBytes);
    } else {
        appendVarInt(buf, static_cast<uint64_t>(scriptBytes.size()) + 6);
        buf.append(scriptBytes);
    }
}

QByteArray fixedTxid(uint8_t seed) {
    QByteArray r(32, Qt::Uninitialized);
    for (int i = 0; i < 32; ++i) r[i] = static_cast<char>(seed + i);
    return r;
}

// The reader writes txids to the stream in Core's "internal" byte order, but emits them in
// Fulcrum's "display" byte order (reversed) — this alignment is load-bearing; see the
// nextEntry() comment for why. `expectedTxHash(seed)` gives what the reader should emit for a
// stream-written `fixedTxid(seed)`.
QByteArray expectedTxHash(uint8_t seed) {
    QByteArray r = fixedTxid(seed);
    std::reverse(r.begin(), r.end());
    return r;
}

QByteArray fixedBlockHash() {
    QByteArray r(32, Qt::Uninitialized);
    for (int i = 0; i < 32; ++i) r[i] = static_cast<char>(0xAB ^ i);
    return r;
}

// Build a QBuffer pre-seeded with the given data, opened for read.
std::unique_ptr<QBuffer> makeBuffer(QByteArray data) {
    auto buf = std::make_unique<QBuffer>();
    buf->setData(data);
    buf->open(QIODevice::ReadOnly);
    return buf;
}

} // anonymous namespace

TEST_SUITE(core_utxo_set_reader) {

    // ==============================================
    // Happy-path: header-only, zero coins
    // ==============================================
    TEST_CASE(empty_snapshot_header_only) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0);
        auto buf = makeBuffer(stream);

        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr;
        QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK(err.isEmpty());
        TEST_CHECK_EQUAL(hdr.version, CoreUtxoSetReader::kSupportedVersion);
        TEST_CHECK(hdr.networkMagic == CoreUtxoSetReader::NetworkMagic::Mainnet);
        TEST_CHECK(hdr.baseBlockHash == fixedBlockHash());
        TEST_CHECK_EQUAL(hdr.coinsCount, 0u);

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 0);
        TEST_CHECK_EQUAL(reader.entriesRead(), 0u);
    };

    // ==============================================
    // Happy-path: single P2PKH coin (discriminator 0)
    // ==============================================
    TEST_CASE(single_p2pkh_coin) {
        // Build a hash160 (20 bytes) with a recognizable pattern.
        QByteArray h160(20, Qt::Uninitialized);
        for (int i = 0; i < 20; ++i) h160[i] = static_cast<char>(0x11 + i);

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x01));  // txid
        appendCompactSize(stream, 1);     // one coin in group
        appendCoin(stream, /*outN*/2, /*height*/100, /*coinbase*/false,
                   /*sats*/50'000'000'000ULL, /*specialDisc*/0, h160);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr;
        QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK_EQUAL(hdr.coinsCount, 1u);

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK(err.isEmpty());
        TEST_CHECK(e.txHash == expectedTxHash(0x01));
        TEST_CHECK_EQUAL(e.outN, 2u);
        TEST_CHECK_EQUAL(e.blockHeight, 100u);
        TEST_CHECK(!e.coinbase);
        TEST_CHECK_EQUAL(e.amount, static_cast<int64_t>(50'000'000'000LL));

        // Reconstructed P2PKH: OP_DUP OP_HASH160 <20 push> <h160> OP_EQUALVERIFY OP_CHECKSIG = 25 bytes.
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 25);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[0]), 0x76u);  // OP_DUP
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[1]), 0xa9u);  // OP_HASH160
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[2]), 20u);
        TEST_CHECK(e.scriptPubKey.mid(3, 20) == h160);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[23]), 0x88u); // OP_EQUALVERIFY
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[24]), 0xacu); // OP_CHECKSIG

        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 0);  // EOF
    };

    // ==============================================
    // Happy-path: single P2SH coin (discriminator 1)
    // ==============================================
    TEST_CASE(single_p2sh_coin) {
        QByteArray h160(20, Qt::Uninitialized);
        for (int i = 0; i < 20; ++i) h160[i] = static_cast<char>(0x33 + i);

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x42));
        appendCompactSize(stream, 1);
        appendCoin(stream, 0, 2000, false, 12345, /*specialDisc*/1, h160);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        // P2SH: OP_HASH160 <20 push> <h160> OP_EQUAL = 23 bytes
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 23);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[0]), 0xa9u); // OP_HASH160
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[1]), 20u);
        TEST_CHECK(e.scriptPubKey.mid(2, 20) == h160);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[22]), 0x87u); // OP_EQUAL
    };

    // ==============================================
    // Happy-path: P2PK with compressed pubkey (discriminator 2 or 3)
    // ==============================================
    TEST_CASE(p2pk_compressed) {
        // Any valid-looking x coordinate works for the "nSize in [2,3]" path because
        // DecompressScript doesn't validate EC membership there — it just copies bytes.
        QByteArray x(32, Qt::Uninitialized);
        for (int i = 0; i < 32; ++i) x[i] = static_cast<char>(0x55 + i);

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x11));
        appendCompactSize(stream, 1);
        appendCoin(stream, 7, 500, false, 1, /*specialDisc*/2, x);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        // P2PK compressed: 0x21 0x02 <x32> OP_CHECKSIG = 35 bytes
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 35);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[0]), 33u);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[1]), 0x02u);
        TEST_CHECK(e.scriptPubKey.mid(2, 32) == x);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[34]), 0xacu); // OP_CHECKSIG
    };

    // ==============================================
    // Happy-path: P2PK uncompressed — exercises CPubKey::Decompress via secp256k1
    // ==============================================
    TEST_CASE(p2pk_uncompressed) {
        // We need a real, valid secp256k1 point. Use the known generator point G's x coordinate.
        // G = (0x79BE667EF9DCBBAC55A06295CE870B07029BFCDB2DCE28D959F2815B16F81798,
        //      0x483ADA7726A3C4655DA4FBFC0E1108A8FD17B448A68554199C47D08FFB10D4B8)
        // Gy is even → nSize discriminator 4 (we compressed as 0x02 | Gy_odd_bit = 0x02).
        static const uint8_t g_x[32] = {
            0x79, 0xBE, 0x66, 0x7E, 0xF9, 0xDC, 0xBB, 0xAC, 0x55, 0xA0, 0x62, 0x95,
            0xCE, 0x87, 0x0B, 0x07, 0x02, 0x9B, 0xFC, 0xDB, 0x2D, 0xCE, 0x28, 0xD9,
            0x59, 0xF2, 0x81, 0x5B, 0x16, 0xF8, 0x17, 0x98
        };
        QByteArray x(reinterpret_cast<const char*>(g_x), 32);

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x22));
        appendCompactSize(stream, 1);
        // nSize=4 signals "y is even" (0x04 = 0x02 + 2), decompressor will reconstruct full 65-byte pubkey.
        appendCoin(stream, 0, 1, true, 50 * 100'000'000ULL, /*specialDisc*/4, x);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        // Uncompressed P2PK: 0x41 <65 pubkey starting 0x04> OP_CHECKSIG = 67 bytes
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 67);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[0]), 65u);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[1]), 0x04u);
        // Bytes [2..34) are the x coordinate.
        TEST_CHECK(e.scriptPubKey.mid(2, 32) == x);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[66]), 0xacu);
        TEST_CHECK(e.coinbase);
    };

    // ==============================================
    // Happy-path: raw (non-special) script, e.g. P2WPKH
    // ==============================================
    TEST_CASE(raw_script_p2wpkh) {
        // P2WPKH: OP_0 <20-byte push> <h160> = 22 bytes total
        QByteArray witness(22, Qt::Uninitialized);
        witness[0] = 0x00;
        witness[1] = 0x14;
        for (int i = 0; i < 20; ++i) witness[2 + i] = static_cast<char>(0x70 + i);

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x33));
        appendCompactSize(stream, 1);
        appendCoin(stream, 1, 50, false, 100'000'000ULL, /*specialDisc*/-1, witness);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK(e.scriptPubKey == witness);
    };

    // ==============================================
    // Happy-path: zero-length raw script (nSize = 6)
    // ==============================================
    TEST_CASE(raw_zero_length_script) {
        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0xAA));
        appendCompactSize(stream, 1);
        appendCoin(stream, 0, 0, false, 0, /*specialDisc*/-1, QByteArray{});

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 0);
        TEST_CHECK_EQUAL(e.amount, 0);
    };

    // ==============================================
    // Happy-path: multiple coins per txid group, multiple groups
    // ==============================================
    TEST_CASE(multiple_txids_and_multi_coin_groups) {
        QByteArray h160a(20, '\x01');
        QByteArray h160b(20, '\x02');
        QByteArray h160c(20, '\x03');

        QByteArray stream = makeHeader(fixedBlockHash(), 3);

        // Group 1: txid A, 2 coins
        stream.append(fixedTxid(0x10));
        appendCompactSize(stream, 2);
        appendCoin(stream, 0, 100, true,  50 * 100'000'000ULL, 0, h160a);
        appendCoin(stream, 5, 100, true,  12'345,              0, h160b);

        // Group 2: txid B, 1 coin
        stream.append(fixedTxid(0x20));
        appendCompactSize(stream, 1);
        appendCoin(stream, 0, 200, false, 999, 0, h160c);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK_EQUAL(hdr.coinsCount, 3u);

        CoreUtxoSetReader::Entry e;

        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK(e.txHash == expectedTxHash(0x10));
        TEST_CHECK_EQUAL(e.outN, 0u);
        TEST_CHECK(e.coinbase);

        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK(e.txHash == expectedTxHash(0x10));
        TEST_CHECK_EQUAL(e.outN, 5u);
        TEST_CHECK_EQUAL(e.amount, static_cast<int64_t>(12345));

        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK(e.txHash == expectedTxHash(0x20));
        TEST_CHECK_EQUAL(e.outN, 0u);
        TEST_CHECK(!e.coinbase);

        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 0);  // EOF
        TEST_CHECK_EQUAL(reader.entriesRead(), 3u);
    };

    // ==============================================
    // Failure: bad magic → readHeader returns false
    // ==============================================
    TEST_CASE(bad_magic_rejected) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0,
                                       CoreUtxoSetReader::NetworkMagic::Mainnet,
                                       CoreUtxoSetReader::kSupportedVersion,
                                       /*validMagic=*/false);
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(!reader.readHeader(&hdr, &err));
        TEST_CHECK(err.contains("magic"));
    };

    // ==============================================
    // Failure: unsupported version
    // ==============================================
    TEST_CASE(unsupported_version_rejected) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0,
                                       CoreUtxoSetReader::NetworkMagic::Mainnet,
                                       /*version*/999);
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(!reader.readHeader(&hdr, &err));
        TEST_CHECK(err.contains("version"));
    };

    // ==============================================
    // Failure: truncated header (fewer than 51 bytes)
    // ==============================================
    TEST_CASE(truncated_header_rejected) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0);
        stream.truncate(stream.size() - 5);  // chop the last 5 bytes of coinsCount field
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(!reader.readHeader(&hdr, &err));
    };

    // ==============================================
    // Failure: truncated body (declared 1 coin, body stops early)
    // ==============================================
    TEST_CASE(truncated_body_rejected) {
        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        // Only write the txid — no count field or coin payload.
        stream.append(fixedTxid(0xFE));
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), -1);
        TEST_CHECK(!err.isEmpty());
    };

    // ==============================================
    // Failure: zero-count group is malformed (Bitcoin Core never emits this)
    // ==============================================
    TEST_CASE(zero_count_group_rejected) {
        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0xC0));
        appendCompactSize(stream, 0);  // zero coins → malformed
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), -1);
    };

    // ==============================================
    // API contract: calling readHeader twice is an error
    // ==============================================
    TEST_CASE(read_header_twice_errors) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0);
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK(!reader.readHeader(&hdr, &err));
    };

    // ==============================================
    // API contract: calling nextEntry before readHeader is an error
    // ==============================================
    TEST_CASE(next_entry_before_header_errors) {
        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Entry e; QString err;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), -1);
    };

    // ==============================================
    // Amount compression property: decompressed(compressed(n)) == n across a broad range
    // ==============================================
    TEST_CASE(amount_compression_round_trip) {
        const std::vector<uint64_t> samples = {
            0ULL, 1ULL, 9ULL, 10ULL, 99ULL, 100ULL,
            12'345ULL, 50'000'000'000ULL, 2'099'999'999'999'999ULL,
            21'000'000ULL * 100'000'000ULL,  // MAX_MONEY
        };
        // Write each sample as a single-coin snapshot and verify the reader recovers it.
        for (uint64_t sats : samples) {
            QByteArray h160(20, '\x44');
            QByteArray stream = makeHeader(fixedBlockHash(), 1);
            stream.append(fixedTxid(0x55));
            appendCompactSize(stream, 1);
            appendCoin(stream, 0, 1, false, sats, 0, h160);

            auto buf = makeBuffer(stream);
            CoreUtxoSetReader::Reader reader(buf.get());
            CoreUtxoSetReader::Header hdr; QString err;
            TEST_CHECK(reader.readHeader(&hdr, &err));
            CoreUtxoSetReader::Entry e;
            TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
            TEST_CHECK_EQUAL(static_cast<uint64_t>(e.amount), sats);
        }
    };

    // ==============================================
    // Large-count group (crosses CompactSize 1-byte → 3-byte boundary for group count)
    // ==============================================
    TEST_CASE(large_group_compactsize_boundary) {
        const uint64_t n = 300;  // > 253, triggers the 0xfd + u16 encoding
        QByteArray h160(20, '\xcc');
        QByteArray stream = makeHeader(fixedBlockHash(), n);
        stream.append(fixedTxid(0x66));
        appendCompactSize(stream, n);
        for (uint64_t i = 0; i < n; ++i) {
            appendCoin(stream, static_cast<uint32_t>(i), 42, false,
                       100ULL * (i + 1), 0, h160);
        }
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK_EQUAL(hdr.coinsCount, n);

        CoreUtxoSetReader::Entry e;
        uint64_t seen = 0;
        while (true) {
            int r = reader.nextEntry(&e, &err);
            if (r == 0) break;
            TEST_CHECK_EQUAL(r, 1);
            TEST_CHECK_EQUAL(e.outN, static_cast<uint32_t>(seen));
            TEST_CHECK_EQUAL(static_cast<uint64_t>(e.amount), 100ULL * (seen + 1));
            ++seen;
        }
        TEST_CHECK_EQUAL(seen, n);
    };

    // ==============================================
    // Height + coinbase flag encoding: verify odd/even code behavior
    // ==============================================
    TEST_CASE(height_coinbase_encoding) {
        QByteArray h160(20, '\x11');
        QByteArray stream = makeHeader(fixedBlockHash(), 4);

        // Build four coins with different (height, coinbase) combinations.
        struct Case { uint32_t h; bool cb; };
        const Case cases[] = {
            {0, false}, {0, true}, {1'000'000, false}, {1'000'000, true},
        };

        stream.append(fixedTxid(0x77));
        appendCompactSize(stream, 4);
        for (uint32_t i = 0; i < 4; ++i) {
            appendCoin(stream, i, cases[i].h, cases[i].cb, 1, 0, h160);
        }

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        for (uint32_t i = 0; i < 4; ++i) {
            TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
            TEST_CHECK_EQUAL(e.blockHeight, cases[i].h);
            TEST_CHECK_EQUAL(e.coinbase, cases[i].cb);
        }
    };

    // ==============================================
    // Overlong script → replaced with single-byte OP_RETURN (matches Core behavior)
    // ==============================================
    TEST_CASE(overlong_script_collapses_to_op_return) {
        // nSize encoded as (kMaxScriptSize + 1 + 6) triggers the "too long" branch.
        const uint64_t overlong = CoreUtxoSetReader::kMaxScriptSize + 1;
        QByteArray script(static_cast<int>(overlong), '\xde');

        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x88));
        appendCompactSize(stream, 1);
        appendCompactSize(stream, 0);                              // outN
        appendVarInt(stream, (0u << 1) | 0u);                      // code: height=0, coinbase=false
        appendVarInt(stream, compressAmount(1));                   // amount = 1 sat
        appendVarInt(stream, static_cast<uint64_t>(overlong) + 6); // raw script nSize
        stream.append(script);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), 1);
        TEST_CHECK_EQUAL(e.scriptPubKey.size(), 1);
        TEST_CHECK_EQUAL(static_cast<uint8_t>(e.scriptPubKey[0]), 0x6au); // OP_RETURN
    };

    // ==============================================
    // Invalid special-script EC point (0x04/0x05 branch) → error
    // ==============================================
    TEST_CASE(invalid_p2pk_uncompressed_ec_point) {
        // All-zero x coordinate is not on the curve → secp256k1_ec_pubkey_parse fails.
        QByteArray x(32, '\x00');
        QByteArray stream = makeHeader(fixedBlockHash(), 1);
        stream.append(fixedTxid(0x99));
        appendCompactSize(stream, 1);
        appendCoin(stream, 0, 1, false, 1, /*specialDisc*/4, x);

        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));

        CoreUtxoSetReader::Entry e;
        TEST_CHECK_EQUAL(reader.nextEntry(&e, &err), -1);
    };

    // ==============================================
    // Non-Mainnet network magic (Testnet4) parses cleanly and is reported back
    // ==============================================
    TEST_CASE(testnet4_network_magic_preserved) {
        QByteArray stream = makeHeader(fixedBlockHash(), 0,
                                       CoreUtxoSetReader::NetworkMagic::Testnet4);
        auto buf = makeBuffer(stream);
        CoreUtxoSetReader::Reader reader(buf.get());
        CoreUtxoSetReader::Header hdr; QString err;
        TEST_CHECK(reader.readHeader(&hdr, &err));
        TEST_CHECK(hdr.networkMagic == CoreUtxoSetReader::NetworkMagic::Testnet4);
    };

} TEST_SUITE_END()
