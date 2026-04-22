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
#include "Tests.h"

#include <QBuffer>
#include <QByteArray>
#include <QString>

#include <cstdint>
#include <cstring>
#include <vector>

namespace {

using FulcrumSnapshot::Entry;
using FulcrumSnapshot::Header;
using FulcrumSnapshot::Reader;
using FulcrumSnapshot::Writer;

// Build a reproducible 32-byte hash from a seed. Helps tests stay independent
// of the RNG state and makes expected values deterministic.
QByteArray makeHash(std::uint32_t seed) {
    QByteArray hash(FulcrumSnapshot::kHashLen, Qt::Uninitialized);
    for (int i = 0; i < hash.size(); ++i) {
        hash.data()[i] = static_cast<char>((seed + 31u * static_cast<std::uint32_t>(i)) & 0xffu);
    }
    return hash;
}

// Construct a synthetic script. The length scales with seed so test coverage
// includes both short and moderately long scripts.
QByteArray makeScript(std::uint32_t seed, std::size_t len) {
    QByteArray script(static_cast<int>(len), Qt::Uninitialized);
    for (std::size_t i = 0; i < len; ++i) {
        script.data()[i] = static_cast<char>((seed * 13u + static_cast<std::uint32_t>(i) * 7u) & 0xffu);
    }
    return script;
}

Entry makeEntry(std::uint32_t i, std::size_t scriptLen) {
    Entry e;
    e.txHash = makeHash(i);
    e.outN = (i * 2654435761u) & 0xffffffu;        // spread values in IONum space
    e.amount = static_cast<std::int64_t>(i) * 12345LL + 1LL;
    e.height = (i * 101u) % 800000u;
    e.isCoinbase = (i % 7u) == 0;                  // mix both flag states
    e.scriptPubKey = makeScript(i, scriptLen);
    return e;
}

// ----------------------------------------------------------------------------
// Write a complete snapshot to a QByteArray via QBuffer, then read it back
// and validate every entry round-trips.
// ----------------------------------------------------------------------------
void testRoundTrip(std::uint64_t nEntries, std::size_t scriptLen) {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        TEST_CHECK(buf.open(QIODevice::WriteOnly | QIODevice::Truncate));
        Writer w(&buf);

        Header hdr;
        hdr.version = FulcrumSnapshot::kFormatVersion;
        hdr.flags = 0;
        hdr.blockHash = makeHash(0xdeadbeef);
        hdr.blockHeight = 123456;
        hdr.utxoCount = nEntries;

        QString err;
        TEST_CHECK_MESSAGE(w.writeHeader(hdr, &err), err.toStdString());

        for (std::uint64_t i = 0; i < nEntries; ++i) {
            TEST_CHECK_MESSAGE(w.writeEntry(makeEntry(static_cast<std::uint32_t>(i), scriptLen), &err),
                               err.toStdString());
        }
        TEST_CHECK_MESSAGE(w.finalize(&err), err.toStdString());
    }

    // Expected size: header + nEntries * (52 + scriptLen) + 4 (CRC)
    const std::uint64_t expectedSize = FulcrumSnapshot::kHeaderSize
                                     + nEntries * (FulcrumSnapshot::kHashLen + 4 + 8 + 4 + 4 + scriptLen)
                                     + FulcrumSnapshot::kFooterSize;
    TEST_CHECK_EQUAL(static_cast<std::uint64_t>(backing.size()), expectedSize);

    {
        QBuffer buf(&backing);
        TEST_CHECK(buf.open(QIODevice::ReadOnly));
        Reader r(&buf);

        QString err;
        Header hdr;
        TEST_CHECK_MESSAGE(r.readHeader(&hdr, &err), err.toStdString());
        TEST_CHECK_EQUAL(hdr.version, FulcrumSnapshot::kFormatVersion);
        TEST_CHECK_EQUAL(hdr.utxoCount, nEntries);
        TEST_CHECK_EQUAL(hdr.blockHeight, 123456u);
        TEST_CHECK(hdr.blockHash == makeHash(0xdeadbeef));

        for (std::uint64_t i = 0; i < nEntries; ++i) {
            Entry got;
            TEST_CHECK_MESSAGE(r.nextEntry(&got, &err), err.toStdString());
            const Entry want = makeEntry(static_cast<std::uint32_t>(i), scriptLen);
            TEST_CHECK(got.txHash == want.txHash);
            TEST_CHECK_EQUAL(got.outN, want.outN);
            TEST_CHECK_EQUAL(got.amount, want.amount);
            TEST_CHECK_EQUAL(got.height, want.height);
            TEST_CHECK_EQUAL(got.isCoinbase, want.isCoinbase);
            TEST_CHECK(got.scriptPubKey == want.scriptPubKey);
        }

        // One past the last entry should return false *without* populating err.
        QString noErr;
        Entry ignored;
        TEST_CHECK(!r.nextEntry(&ignored, &noErr));
        TEST_CHECK(noErr.isEmpty());
        TEST_CHECK(!r.hasError());

        TEST_CHECK_MESSAGE(r.verifyFooter(&err), err.toStdString());
        TEST_CHECK_EQUAL(r.entriesRead(), nEntries);
    }
}

// ----------------------------------------------------------------------------
// Bad magic should reject the header and mark the reader in error.
// ----------------------------------------------------------------------------
void testBadMagic() {
    QByteArray backing(static_cast<int>(FulcrumSnapshot::kHeaderSize), '\0');
    // Fill with something that is not "FSSS" in the magic slot.
    backing[0] = 'X'; backing[1] = 'X'; backing[2] = 'X'; backing[3] = 'X';

    QBuffer buf(&backing);
    TEST_CHECK(buf.open(QIODevice::ReadOnly));
    Reader r(&buf);

    Header hdr;
    QString err;
    TEST_CHECK(!r.readHeader(&hdr, &err));
    TEST_CHECK(err.contains("magic"));
    TEST_CHECK(r.hasError());
}

// ----------------------------------------------------------------------------
// Unsupported version byte should be rejected.
// ----------------------------------------------------------------------------
void testBadVersion() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(1);
        hdr.utxoCount = 0;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.finalize(&err));
    }
    // Tamper: change the version byte to something unsupported.
    backing[FulcrumSnapshot::kMagicLen] = static_cast<char>(0xff);

    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    Header hdr;
    QString err;
    TEST_CHECK(!r.readHeader(&hdr, &err));
    TEST_CHECK(err.contains("version"));
}

// ----------------------------------------------------------------------------
// A truncated entry stream should fail in nextEntry, not in verifyFooter.
// ----------------------------------------------------------------------------
void testTruncatedEntries() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(2);
        hdr.utxoCount = 3;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.writeEntry(makeEntry(0, 10), &err));
        TEST_CHECK(w.writeEntry(makeEntry(1, 10), &err));
        TEST_CHECK(w.writeEntry(makeEntry(2, 10), &err));
        TEST_CHECK(w.finalize(&err));
    }
    // Chop off the last 20 bytes — that clips into the footer and the last
    // entry's script, guaranteeing a short read mid-entry.
    backing.truncate(backing.size() - 20);

    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));

    Entry got;
    // First two entries should succeed.
    TEST_CHECK(r.nextEntry(&got, &err));
    TEST_CHECK(r.nextEntry(&got, &err));
    // Third entry should fail with an EOF-style error.
    QString ferr;
    TEST_CHECK(!r.nextEntry(&got, &ferr));
    TEST_CHECK(!ferr.isEmpty());
    TEST_CHECK(r.hasError());
}

// ----------------------------------------------------------------------------
// A tampered byte in an entry payload should trip the CRC check.
// ----------------------------------------------------------------------------
void testCrcMismatch() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(3);
        hdr.utxoCount = 5;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        for (std::uint32_t i = 0; i < 5; ++i) {
            TEST_CHECK(w.writeEntry(makeEntry(i, 22), &err));
        }
        TEST_CHECK(w.finalize(&err));
    }
    // Flip one bit in the middle of the file. Picking a byte well clear of
    // header and footer — it will be part of some entry's payload.
    const int tamperAt = backing.size() / 2;
    backing[tamperAt] = backing[tamperAt] ^ 0x01;

    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    Entry got;
    for (std::uint32_t i = 0; i < 5; ++i) {
        TEST_CHECK(r.nextEntry(&got, &err)); // byte-level corruption doesn't stop reads
    }
    QString cerr;
    TEST_CHECK(!r.verifyFooter(&cerr));
    TEST_CHECK(cerr.contains("CRC"));
}

// ----------------------------------------------------------------------------
// Writer must refuse to finalize if entry count doesn't match the declared
// utxoCount from the header.
// ----------------------------------------------------------------------------
void testUnderflowFinalize() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = makeHash(4);
    hdr.utxoCount = 2; // claims two entries
    QString err;
    TEST_CHECK(w.writeHeader(hdr, &err));
    TEST_CHECK(w.writeEntry(makeEntry(0, 8), &err));
    // Only one written so far; finalize should reject.
    QString ferr;
    TEST_CHECK(!w.finalize(&ferr));
    TEST_CHECK(ferr.contains("declared"));
}

// ----------------------------------------------------------------------------
// Writer must refuse to write more entries than the declared count.
// ----------------------------------------------------------------------------
void testOverflowWrite() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = makeHash(5);
    hdr.utxoCount = 1;
    QString err;
    TEST_CHECK(w.writeHeader(hdr, &err));
    TEST_CHECK(w.writeEntry(makeEntry(0, 4), &err));
    QString oerr;
    TEST_CHECK(!w.writeEntry(makeEntry(1, 4), &oerr));
    TEST_CHECK(oerr.contains("declared"));
}

// ----------------------------------------------------------------------------
// isCoinbase flag must encode and decode correctly, and must NOT leak into
// the height field's low-31-bit payload.
// ----------------------------------------------------------------------------
void testCoinbaseFlagEncoding() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(6);
        hdr.utxoCount = 4;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));

        Entry a = makeEntry(10, 3); a.height = 0;         a.isCoinbase = true;
        Entry b = makeEntry(11, 3); b.height = 1;         b.isCoinbase = false;
        Entry c = makeEntry(12, 3); c.height = 0x7fffffff; c.isCoinbase = true;  // max allowed height
        Entry d = makeEntry(13, 3); d.height = 799999;    d.isCoinbase = false;

        TEST_CHECK(w.writeEntry(a, &err));
        TEST_CHECK(w.writeEntry(b, &err));
        TEST_CHECK(w.writeEntry(c, &err));
        TEST_CHECK(w.writeEntry(d, &err));
        TEST_CHECK(w.finalize(&err));
    }
    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    Entry got;

    TEST_CHECK(r.nextEntry(&got, &err)); TEST_CHECK_EQUAL(got.height, 0u);         TEST_CHECK(got.isCoinbase);
    TEST_CHECK(r.nextEntry(&got, &err)); TEST_CHECK_EQUAL(got.height, 1u);         TEST_CHECK(!got.isCoinbase);
    TEST_CHECK(r.nextEntry(&got, &err)); TEST_CHECK_EQUAL(got.height, 0x7fffffffu); TEST_CHECK(got.isCoinbase);
    TEST_CHECK(r.nextEntry(&got, &err)); TEST_CHECK_EQUAL(got.height, 799999u);    TEST_CHECK(!got.isCoinbase);
    TEST_CHECK(r.verifyFooter(&err));
}

// ----------------------------------------------------------------------------
// Empty snapshot (declared 0 entries) must round-trip cleanly.
// ----------------------------------------------------------------------------
void testEmpty() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(7);
        hdr.utxoCount = 0;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.finalize(&err));
    }
    TEST_CHECK_EQUAL(static_cast<std::uint64_t>(backing.size()),
                     FulcrumSnapshot::kHeaderSize + FulcrumSnapshot::kFooterSize);

    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    TEST_CHECK_EQUAL(hdr.utxoCount, 0u);

    QString noErr;
    Entry e;
    TEST_CHECK(!r.nextEntry(&e, &noErr));
    TEST_CHECK(noErr.isEmpty());
    TEST_CHECK(r.verifyFooter(&err));
}

// ----------------------------------------------------------------------------
// Trailing garbage after the footer must be detected.
// ----------------------------------------------------------------------------
void testTrailingGarbage() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(8);
        hdr.utxoCount = 1;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.writeEntry(makeEntry(0, 5), &err));
        TEST_CHECK(w.finalize(&err));
    }
    backing.append(QByteArray(16, 'X')); // append junk after footer

    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    Entry got;
    TEST_CHECK(r.nextEntry(&got, &err));
    QString terr;
    TEST_CHECK(!r.verifyFooter(&terr));
    TEST_CHECK(terr.contains("Trailing"));
}

// ----------------------------------------------------------------------------
// Script length bound is enforced: attempting to write past kMaxScriptLen
// must be rejected, and a tampered length field on read must be rejected.
// ----------------------------------------------------------------------------
void testScriptLenBound() {
    // Write side: oversized script rejected.
    {
        QByteArray backing;
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(9);
        hdr.utxoCount = 1;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));

        Entry e = makeEntry(0, 10);
        e.scriptPubKey = QByteArray(static_cast<int>(FulcrumSnapshot::kMaxScriptLen) + 1, 'A');
        QString oerr;
        TEST_CHECK(!w.writeEntry(e, &oerr));
        TEST_CHECK(oerr.contains("maximum"));
    }
    // Read side: tampered scriptLen field beyond bound is rejected.
    {
        QByteArray backing;
        {
            QBuffer buf(&backing);
            buf.open(QIODevice::WriteOnly);
            Writer w(&buf);
            Header hdr;
            hdr.blockHash = makeHash(10);
            hdr.utxoCount = 1;
            QString err;
            TEST_CHECK(w.writeHeader(hdr, &err));
            TEST_CHECK(w.writeEntry(makeEntry(0, 10), &err));
            TEST_CHECK(w.finalize(&err));
        }
        // The scriptLen field sits at offset:
        //   kHeaderSize + kHashLen + 4 (outN) + 8 (amount) + 4 (height)
        const int scrLenOff = static_cast<int>(FulcrumSnapshot::kHeaderSize + FulcrumSnapshot::kHashLen + 4 + 8 + 4);
        // Overwrite with a huge value (little-endian).
        backing[scrLenOff + 0] = static_cast<char>(0x00);
        backing[scrLenOff + 1] = static_cast<char>(0x00);
        backing[scrLenOff + 2] = static_cast<char>(0x00);
        backing[scrLenOff + 3] = static_cast<char>(0x10); // 0x10000000 >> kMaxScriptLen

        QBuffer buf(&backing);
        buf.open(QIODevice::ReadOnly);
        Reader r(&buf);
        QString err;
        Header hdr;
        TEST_CHECK(r.readHeader(&hdr, &err));
        QString serr;
        Entry got;
        TEST_CHECK(!r.nextEntry(&got, &serr));
        TEST_CHECK(serr.contains("maximum"));
    }
}

// ----------------------------------------------------------------------------
// Defensive-programming guards: each of these paths is reachable only by
// misuse; the tests ensure the relevant error strings surface.
// ----------------------------------------------------------------------------
void testNextEntryBeforeHeader() {
    QByteArray backing(100, '\0');
    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    Entry got;
    QString err;
    // Must fail because no header has been consumed.
    TEST_CHECK(!r.nextEntry(&got, &err));
    TEST_CHECK(err.contains("readHeader"));
    TEST_CHECK(r.hasError());
}

void testReadHeaderTwice() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(101);
        hdr.utxoCount = 0;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.finalize(&err));
    }
    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    QString err2;
    TEST_CHECK(!r.readHeader(&hdr, &err2));
    TEST_CHECK(err2.contains("already"));
}

void testWriteHeaderTwice() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = makeHash(102);
    hdr.utxoCount = 0;
    QString err;
    TEST_CHECK(w.writeHeader(hdr, &err));
    QString err2;
    TEST_CHECK(!w.writeHeader(hdr, &err2));
    TEST_CHECK(err2.contains("already"));
}

void testFinalizeTwice() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = makeHash(103);
    hdr.utxoCount = 0;
    QString err;
    TEST_CHECK(w.writeHeader(hdr, &err));
    TEST_CHECK(w.finalize(&err));
    QString err2;
    TEST_CHECK(!w.finalize(&err2));
    TEST_CHECK(err2.contains("already"));
}

void testWriteHeaderWrongHashLen() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = QByteArray(10, '\0'); // wrong length
    hdr.utxoCount = 0;
    QString err;
    TEST_CHECK(!w.writeHeader(hdr, &err));
    TEST_CHECK(err.contains("blockHash"));
}

void testWriteEntryWrongTxHashLen() {
    QByteArray backing;
    QBuffer buf(&backing);
    buf.open(QIODevice::WriteOnly);
    Writer w(&buf);
    Header hdr;
    hdr.blockHash = makeHash(104);
    hdr.utxoCount = 1;
    QString err;
    TEST_CHECK(w.writeHeader(hdr, &err));
    Entry e = makeEntry(0, 3);
    e.txHash = QByteArray(8, 'X'); // wrong length
    QString eerr;
    TEST_CHECK(!w.writeEntry(e, &eerr));
    TEST_CHECK(eerr.contains("txHash"));
}

void testVerifyFooterBeforeAllEntries() {
    QByteArray backing;
    {
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(105);
        hdr.utxoCount = 2;
        QString err;
        TEST_CHECK(w.writeHeader(hdr, &err));
        TEST_CHECK(w.writeEntry(makeEntry(0, 4), &err));
        TEST_CHECK(w.writeEntry(makeEntry(1, 4), &err));
        TEST_CHECK(w.finalize(&err));
    }
    QBuffer buf(&backing);
    buf.open(QIODevice::ReadOnly);
    Reader r(&buf);
    QString err;
    Header hdr;
    TEST_CHECK(r.readHeader(&hdr, &err));
    // Read only 1 of 2 entries, then try to verify footer prematurely.
    Entry got;
    TEST_CHECK(r.nextEntry(&got, &err));
    QString verr;
    TEST_CHECK(!r.verifyFooter(&verr));
    TEST_CHECK(verr.contains("entries read"));
}

// ----------------------------------------------------------------------------
// Determinism guard: the same header+entries must produce the same footer
// bytes every time. Catches any non-determinism in the CRC path (e.g. a
// static accidentally not reset between runs, an uninitialized byte leaking
// into the folded stream) without requiring a reference implementation.
// ----------------------------------------------------------------------------
void testCrcDeterminism() {
    auto makeSnapshot = []{
        QByteArray backing;
        QBuffer buf(&backing);
        buf.open(QIODevice::WriteOnly);
        Writer w(&buf);
        Header hdr;
        hdr.blockHash = makeHash(12345);
        hdr.blockHeight = 42;
        hdr.utxoCount = 3;
        QString err;
        if (!w.writeHeader(hdr, &err)) throw std::runtime_error(err.toStdString());
        for (std::uint32_t i = 0; i < 3; ++i) {
            if (!w.writeEntry(makeEntry(i, 17), &err))
                throw std::runtime_error(err.toStdString());
        }
        if (!w.finalize(&err)) throw std::runtime_error(err.toStdString());
        return backing;
    };
    const QByteArray a = makeSnapshot();
    const QByteArray b = makeSnapshot();
    TEST_CHECK(a == b); // byte-for-byte identical across runs
    TEST_CHECK(!a.isEmpty());

    // Footer is nonzero: a CRC that comes back as all-zeros would be a strong signal something
    // is wrong with the table or initial state (0xffffffff pre-xor XORed against itself).
    const int footOff = a.size() - 4;
    bool anyNonZero = false;
    for (int i = 0; i < 4; ++i) {
        if (a[footOff + i] != 0) { anyNonZero = true; break; }
    }
    TEST_CHECK(anyNonZero);
}

} // namespace

TEST_SUITE(fulcrum_snapshot)
TEST_CASE(round_trip_empty) { testEmpty(); };
TEST_CASE(round_trip_small_scripts) { testRoundTrip(/*n=*/32, /*scriptLen=*/25); };
TEST_CASE(round_trip_zero_length_scripts) { testRoundTrip(/*n=*/8, /*scriptLen=*/0); };
TEST_CASE(round_trip_larger) { testRoundTrip(/*n=*/1000, /*scriptLen=*/71); };
TEST_CASE(bad_magic) { testBadMagic(); };
TEST_CASE(bad_version) { testBadVersion(); };
TEST_CASE(truncated_entries) { testTruncatedEntries(); };
TEST_CASE(crc_mismatch) { testCrcMismatch(); };
TEST_CASE(writer_finalize_underflow) { testUnderflowFinalize(); };
TEST_CASE(writer_overflow) { testOverflowWrite(); };
TEST_CASE(coinbase_flag_encoding) { testCoinbaseFlagEncoding(); };
TEST_CASE(trailing_garbage) { testTrailingGarbage(); };
TEST_CASE(script_len_bound) { testScriptLenBound(); };
TEST_CASE(next_entry_before_header) { testNextEntryBeforeHeader(); };
TEST_CASE(read_header_twice) { testReadHeaderTwice(); };
TEST_CASE(write_header_twice) { testWriteHeaderTwice(); };
TEST_CASE(finalize_twice) { testFinalizeTwice(); };
TEST_CASE(write_header_wrong_hash_len) { testWriteHeaderWrongHashLen(); };
TEST_CASE(write_entry_wrong_txhash_len) { testWriteEntryWrongTxHashLen(); };
TEST_CASE(verify_footer_before_all_entries) { testVerifyFooterBeforeAllEntries(); };
TEST_CASE(crc_determinism) { testCrcDeterminism(); };
TEST_SUITE_END()
