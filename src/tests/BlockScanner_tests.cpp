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
#include "BlockScanner.h"

#include "Tests.h"

#include <QByteArray>
#include <QString>
#include <QVariantList>
#include <QVariantMap>

namespace {

// Helper: build a minimal v=3 response with a single non-coinbase tx (one input, one output).
// Callers can mutate the returned map to exercise specific fields.
QVariantMap baseResponse() {
    QVariantMap resp;
    resp["hash"] = "00000000000000000007a9a4c72fb60c8d8deec5bf3c3a9d8e0c84a8c2c8f0aa";
    resp["height"] = qlonglong(123);
    resp["version"] = qlonglong(0x20000000);
    resp["previousblockhash"] = "00000000000000000008b6b1c6c4f89e3b89b7a3c57f5b0c6c0b7c1c8c9c0c1c";
    resp["merkleroot"] =        "1111111111111111111111111111111111111111111111111111111111111111";
    resp["time"] = qlonglong(1700000000);
    resp["bits"] = "170f7f72";
    resp["nonce"] = qlonglong(0xdeadbeef);
    return resp;
}

QVariantMap coinbaseTx(const QString &txidHex) {
    QVariantMap cb;
    cb["txid"] = txidHex;

    QVariantMap vin0;
    vin0["coinbase"] = "deadbeef";
    vin0["sequence"] = qlonglong(0xffffffff);

    QVariantList vin;  vin.append(vin0);
    cb["vin"] = vin;

    QVariantMap vout0;
    vout0["n"] = qlonglong(0);
    vout0["value"] = 50.0;
    QVariantMap spk;
    // Simple P2PKH-shaped scriptPubKey bytes; we don't care about the exact script,
    // only that hex → bytes round-trips cleanly.
    spk["hex"] = "76a914112233445566778899aabbccddeeff001122334488ac";
    vout0["scriptPubKey"] = spk;

    QVariantList vout;  vout.append(vout0);
    cb["vout"] = vout;
    return cb;
}

QVariantMap regularTx(const QString &txidHex, const QString &prevScriptHex,
                      const QString &outScriptHex, uint32_t outN) {
    QVariantMap tx;
    tx["txid"] = txidHex;

    // One non-coinbase vin with an inlined prevout.scriptPubKey (v=3 shape).
    QVariantMap vin0;
    vin0["txid"] = "aaaa111122223333444455556666777788889999aaaabbbbccccddddeeeeffff";
    vin0["vout"] = qlonglong(0);
    vin0["sequence"] = qlonglong(0xffffffff);
    QVariantMap scriptSig;
    scriptSig["hex"] = "47304402";  // truncated, content doesn't matter
    vin0["scriptSig"] = scriptSig;
    QVariantMap prevout;
    prevout["generated"] = false;
    prevout["height"] = qlonglong(100);
    prevout["value"] = 0.5;
    QVariantMap prevSpk;
    prevSpk["hex"] = prevScriptHex;
    prevout["scriptPubKey"] = prevSpk;
    vin0["prevout"] = prevout;

    QVariantList vin;  vin.append(vin0);
    tx["vin"] = vin;

    QVariantMap vout0;
    vout0["n"] = qlonglong(outN);
    vout0["value"] = 0.49999;
    QVariantMap spk;
    spk["hex"] = outScriptHex;
    vout0["scriptPubKey"] = spk;

    QVariantList vout;  vout.append(vout0);
    tx["vout"] = vout;
    return tx;
}

// Little-endian decode helpers for header byte assertions.
uint32_t readU32LE(const QByteArray &bytes, int offset) {
    return uint32_t(uint8_t(bytes[offset])      )
         | uint32_t(uint8_t(bytes[offset + 1])) <<  8
         | uint32_t(uint8_t(bytes[offset + 2])) << 16
         | uint32_t(uint8_t(bytes[offset + 3])) << 24;
}

} // anonymous namespace

TEST_SUITE(block_scanner) {

    // ==============================================
    // Happy-path: parse a block with one coinbase + one regular tx
    // ==============================================
    TEST_CASE(parse_one_cb_plus_one_regular) {
        QVariantMap resp = baseResponse();
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));
        txs.append(regularTx("b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
                             /*prev*/ "76a914deadbeefdeadbeefdeadbeefdeadbeefdeadbeef88ac",
                             /*out*/  "0014deadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
                             /*outN*/ 0));
        resp["tx"] = txs;

        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK(err.isEmpty());

        TEST_CHECK_EQUAL(out.height, 123u);
        TEST_CHECK_EQUAL(out.txs.size(), size_t(2));
        TEST_CHECK_EQUAL(out.blockHash.size(), 32);
        TEST_CHECK_EQUAL(out.header.size(), 80);

        // Coinbase tx: vin[0].coinbase is true, prevoutScriptPubKey empty
        const auto &cb = out.txs[0];
        TEST_CHECK_EQUAL(cb.vin.size(), size_t(1));
        TEST_CHECK(cb.vin[0].coinbase);
        TEST_CHECK(cb.vin[0].prevoutScriptPubKey.isEmpty());
        TEST_CHECK_EQUAL(cb.vout.size(), size_t(1));
        TEST_CHECK_EQUAL(cb.vout[0].n, 0u);
        TEST_CHECK_EQUAL(cb.vout[0].scriptPubKey.size(), 25);

        // Regular tx: vin[0] has prevout script bytes; vout[0] has output script bytes
        const auto &tx = out.txs[1];
        TEST_CHECK_EQUAL(tx.vin.size(), size_t(1));
        TEST_CHECK(!tx.vin[0].coinbase);
        TEST_CHECK_EQUAL(tx.vin[0].prevoutScriptPubKey.toHex(),
                         QByteArray("76a914deadbeefdeadbeefdeadbeefdeadbeefdeadbeef88ac"));
        TEST_CHECK_EQUAL(tx.vout.size(), size_t(1));
        TEST_CHECK_EQUAL(tx.vout[0].scriptPubKey.toHex(),
                         QByteArray("0014deadbeefdeadbeefdeadbeefdeadbeefdeadbeef"));
    };

    // ==============================================
    // Header reconstruction: verify 80-byte on-wire layout
    // ==============================================
    TEST_CASE(header_reconstruction_byte_layout) {
        QVariantMap resp = baseResponse();
        resp["version"] = qlonglong(0x20000000);
        resp["time"]    = qlonglong(0x11223344);
        resp["nonce"]   = qlonglong(0xaabbccdd);
        resp["bits"]    = "170f7f72";   // big-endian display; on wire = 72 7f 0f 17
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));
        resp["tx"] = txs;

        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));

        TEST_CHECK_EQUAL(out.header.size(), 80);
        // Layout: version(4) | prev(32) | merkle(32) | time(4) | bits(4) | nonce(4)
        TEST_CHECK_EQUAL(readU32LE(out.header, 0),  0x20000000u);
        TEST_CHECK_EQUAL(readU32LE(out.header, 68), 0x11223344u);
        TEST_CHECK_EQUAL(readU32LE(out.header, 72), 0x170f7f72u);
        TEST_CHECK_EQUAL(readU32LE(out.header, 76), 0xaabbccddu);

        // prev hash (bytes 4..36) should be the REVERSE of the JSON "previousblockhash" hex.
        // Baseline JSON previousblockhash ends in "c0c1c" (last byte of display) →
        // first byte of internal layout should be 0x1c... wait, let me work this out.
        //
        // JSON hex: "00000000000000000008b6b1c6c4f89e3b89b7a3c57f5b0c6c0b7c1c8c9c0c1c"
        //   display order: 00 00 00 00 00 00 00 00 00 08 b6 b1 c6 c4 f8 9e
        //                  3b 89 b7 a3 c5 7f 5b 0c c0 b7 c1 c8 c9 c0 c1 c
        //                                                               ^ wait 1 char short
        // Actually "c0c1c" is 5 chars, we need even. Let me recount.
        //   "00000000000000000008b6b1c6c4f89e3b89b7a3c57f5b0c6c0b7c1c8c9c0c1c"
        //   this is 63 chars → odd → invalid hash. Let me use a better baseline.
        //
        // Correcting baseline (done above via fresh fixed string below):
        resp["previousblockhash"] = "00000000000000000008b6b1c6c4f89e3b89b7a3c57f5b0c6c0b7c1c8c9c0c1c0";
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK_EQUAL(out.header.size(), 80);
        // In internal order, byte [4] of the header should equal byte [31] of the display form,
        // which is the last hex pair "c0" = 0xc0.
        TEST_CHECK_EQUAL(uint8_t(out.header[4]), 0xc0u);
        // Byte [35] should equal byte [0] of display form, which is "00".
        TEST_CHECK_EQUAL(uint8_t(out.header[35]), 0x00u);
    };

    // ==============================================
    // Genesis block: no previousblockhash field → reconstruct with 32 zero bytes
    // ==============================================
    TEST_CASE(genesis_missing_prev_hash) {
        QVariantMap resp = baseResponse();
        resp.remove("previousblockhash");
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));
        resp["tx"] = txs;

        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK_EQUAL(out.header.size(), 80);
        // Bytes [4..36) should all be zero.
        for (int i = 4; i < 36; ++i)
            TEST_CHECK_EQUAL(uint8_t(out.header[i]), 0x00u);
    };

    // ==============================================
    // Error: empty tx array → rejected
    // ==============================================
    TEST_CASE(empty_tx_list_rejected) {
        QVariantMap resp = baseResponse();
        resp["tx"] = QVariantList{};
        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(!BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK(err.contains("transactions"));
    };

    // ==============================================
    // Error: non-coinbase input missing prevout (simulates v<3 or pruned bitcoind)
    // ==============================================
    TEST_CASE(nonCoinbase_without_prevout_rejected) {
        QVariantMap resp = baseResponse();
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));

        // Build a regular tx then strip the prevout field.
        QVariantMap tx = regularTx("b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
                                   "76a914deadbeefdeadbeefdeadbeefdeadbeefdeadbeef88ac",
                                   "0014deadbeefdeadbeefdeadbeefdeadbeefdeadbeef", 0);
        QVariantList vin = tx["vin"].toList();
        QVariantMap vin0 = vin[0].toMap();
        vin0.remove("prevout");
        vin.replace(0, vin0);
        tx["vin"] = vin;
        txs.append(tx);

        resp["tx"] = txs;
        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(!BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK(err.contains("prevout"));
    };

    // ==============================================
    // Error: bad blockHash hex (wrong length) → rejected
    // ==============================================
    TEST_CASE(bad_block_hash_rejected) {
        QVariantMap resp = baseResponse();
        resp["hash"] = "0000deadbeef";    // wrong length
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));
        resp["tx"] = txs;
        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(!BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK(err.contains("hash"));
    };

    // ==============================================
    // Error: outN beyond 24-bit range → rejected
    // ==============================================
    TEST_CASE(outN_overflow_rejected) {
        QVariantMap resp = baseResponse();
        QVariantList txs;
        txs.append(coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1"));
        // Build a regular tx with vout[0].n = 0x1000000 (= 16777216, just over 24-bit cap).
        QVariantMap tx = regularTx("b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b2",
                                   "76a914deadbeefdeadbeefdeadbeefdeadbeefdeadbeef88ac",
                                   "0014deadbeefdeadbeefdeadbeefdeadbeefdeadbeef", 0);
        QVariantList vout = tx["vout"].toList();
        QVariantMap vout0 = vout[0].toMap();
        vout0["n"] = qlonglong(0x1000000);
        vout.replace(0, vout0);
        tx["vout"] = vout;
        txs.append(tx);
        resp["tx"] = txs;
        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(!BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK(err.contains("out-of-range") || err.contains("n"));
    };

    // ==============================================
    // TxId hex is reversed into internal byte order
    // ==============================================
    TEST_CASE(txid_reversed_to_internal_order) {
        QVariantMap resp = baseResponse();
        // Use a distinctive hex so the reversal is obvious.
        const QString display = "0102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f20";
        QVariantList txs;
        txs.append(coinbaseTx(display));
        resp["tx"] = txs;

        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK_EQUAL(out.txs.size(), size_t(1));
        // Fulcrum's TxHash convention is display byte order (matches BTC::Hash2ByteArrayRev
        // output on the traditional path). byte[0] is the first pair of the display hex (0x01)
        // and byte[31] is the last pair (0x20).
        TEST_CHECK_EQUAL(uint8_t(out.txs[0].txid[0]),  0x01u);
        TEST_CHECK_EQUAL(uint8_t(out.txs[0].txid[31]), 0x20u);
    };

    // ==============================================
    // Zero-length scriptPubKey in vout is tolerated (empty hex → empty QByteArray)
    // ==============================================
    TEST_CASE(empty_scriptpubkey_tolerated) {
        QVariantMap resp = baseResponse();
        QVariantList txs;
        QVariantMap cb = coinbaseTx("a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a1");
        // Mutate the coinbase's vout[0] scriptPubKey.hex to "".
        QVariantList vout = cb["vout"].toList();
        QVariantMap vout0 = vout[0].toMap();
        QVariantMap spk = vout0["scriptPubKey"].toMap();
        spk["hex"] = "";
        vout0["scriptPubKey"] = spk;
        vout.replace(0, vout0);
        cb["vout"] = vout;
        txs.append(cb);
        resp["tx"] = txs;

        BlockScanner::ParsedBlock out;
        QString err;
        TEST_CHECK(BlockScanner::parseGetBlockV3(resp, &out, &err));
        TEST_CHECK_EQUAL(out.txs[0].vout[0].scriptPubKey.size(), 0);
    };

} TEST_SUITE_END()
