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

#include <QByteArray>
#include <QString>
#include <QVariantList>
#include <QVariantMap>

#include <algorithm>
#include <cstring>
#include <limits>

namespace BlockScanner {

namespace {

// Upper bound on the output index `n`. Fulcrum's CompactTXO packs outN in 3 bytes,
// so values beyond ~16.7M would silently truncate on write. No real transaction
// approaches this — the theoretical standard-relay cap is ~65k outputs.
constexpr uint32_t kMaxOutN = 0xffffffu;

/// Decode a 32-byte hex string reported by bitcoind as "display order" (big-endian)
/// into internal byte order (little-endian). Returns empty QByteArray on parse error.
/// Bitcoin Core reports block hashes and txids reversed from their on-wire byte order
/// so hex-encoding reads naturally — we reverse here to align with Fulcrum's internal
/// `HashX` / `TxHash` / `BlockHash` convention of storing bytes in reversed order.
QByteArray hexDisplayTo32ByteInternal(const QString &hex) {
    if (hex.size() != 64) return {};
    const QByteArray bytes = QByteArray::fromHex(hex.toLatin1());
    if (bytes.size() != 32) return {};
    // bytes is currently "display order". Reverse for internal order.
    QByteArray out(32, Qt::Uninitialized);
    for (int i = 0; i < 32; ++i) out[i] = bytes[31 - i];
    return out;
}

/// Decode an arbitrary-length hex string into raw bytes. Tolerant of empty strings
/// (returns empty QByteArray). Returns empty on parse error; caller distinguishes
/// "empty script" from "bad hex" via expected size / presence in JSON.
QByteArray hexToBytes(const QString &hex) {
    return QByteArray::fromHex(hex.toLatin1());
}

/// Write a 32-bit unsigned int as 4 little-endian bytes, appended to buf.
void appendU32LE(QByteArray &buf, uint32_t v) {
    char tmp[4];
    tmp[0] = char(v & 0xff);
    tmp[1] = char((v >> 8) & 0xff);
    tmp[2] = char((v >> 16) & 0xff);
    tmp[3] = char((v >> 24) & 0xff);
    buf.append(tmp, 4);
}

/// Reconstruct the 80-byte block header from the v=3 response's structural fields.
/// Layout (matches bitcoin/src/primitives/block.h CBlockHeader::Serialize):
///    4B  version (LE int32, signed but packed as u32 bits)
///   32B  previousblockhash (internal order — reversed vs JSON display)
///   32B  merkleroot        (internal order — reversed vs JSON display)
///    4B  time  (LE u32)
///    4B  bits  (LE u32; JSON hex is big-endian display)
///    4B  nonce (LE u32)
bool reconstructHeader(const QVariantMap &resp, QByteArray *headerOut, QString *err) {
    const auto versionVar = resp.value(QStringLiteral("version"));
    const auto prevHashVar = resp.value(QStringLiteral("previousblockhash"));
    const auto merkleRootVar = resp.value(QStringLiteral("merkleroot"));
    const auto timeVar = resp.value(QStringLiteral("time"));
    const auto bitsVar = resp.value(QStringLiteral("bits"));
    const auto nonceVar = resp.value(QStringLiteral("nonce"));

    // The genesis block has no "previousblockhash" field — Bitcoin Core omits it entirely.
    // We substitute the all-zero hash, which matches the on-wire header format.
    QByteArray prevHash;
    if (prevHashVar.isValid() && !prevHashVar.toString().isEmpty()) {
        prevHash = hexDisplayTo32ByteInternal(prevHashVar.toString());
        if (prevHash.size() != 32) {
            if (err) *err = QStringLiteral("bad previousblockhash hex");
            return false;
        }
    } else {
        prevHash = QByteArray(32, '\x00');
    }

    const QByteArray merkleRoot = hexDisplayTo32ByteInternal(merkleRootVar.toString());
    if (merkleRoot.size() != 32) {
        if (err) *err = QStringLiteral("bad merkleroot hex");
        return false;
    }

    bool vok = false, tok = false, bok = false, nok = false;
    const uint32_t version = uint32_t(versionVar.toLongLong(&vok));
    const uint32_t time    = uint32_t(timeVar.toLongLong(&tok));
    const uint32_t nonce   = uint32_t(nonceVar.toLongLong(&nok));

    // `bits` is a hex string in the JSON (e.g. "1d00ffff"). Parse as big-endian uint32;
    // we will write it out in little-endian on the wire.
    const uint32_t bits = bitsVar.toString().toUInt(&bok, 16);

    if (!vok || !tok || !nok || !bok) {
        if (err) *err = QStringLiteral("malformed header scalar (version/time/nonce/bits)");
        return false;
    }

    QByteArray out;
    out.reserve(80);
    appendU32LE(out, version);
    out.append(prevHash);
    out.append(merkleRoot);
    appendU32LE(out, time);
    appendU32LE(out, bits);
    appendU32LE(out, nonce);

    if (out.size() != 80) {
        if (err) *err = QStringLiteral("internal: header reconstruction length mismatch");
        return false;
    }
    *headerOut = std::move(out);
    return true;
}

/// Parse a single tx object from the v=3 response's `tx` array.
/// Returns false on schema mismatch or invalid values; *err populated on return false.
bool parseTx(const QVariantMap &txMap, size_t txIdx, ParsedTx *out, QString *err) {
    const QString txidHex = txMap.value(QStringLiteral("txid")).toString();
    // Fulcrum's TxHash convention is "display" byte order — the same bytes you get by fromHex()'ing
    // the RPC's hex string directly, no reversal. This matches BTC::Hash2ByteArrayRev output used
    // throughout the traditional addBlock path. Do NOT call hexDisplayTo32ByteInternal here (that
    // helper is correct for the 80-byte header's prevHash/merkleRoot, which are in internal order).
    if (txidHex.size() != 64) {
        if (err) *err = QStringLiteral("tx[%1]: bad txid hex").arg(txIdx);
        return false;
    }
    out->txid = QByteArray::fromHex(txidHex.toLatin1());
    if (out->txid.size() != 32) {
        if (err) *err = QStringLiteral("tx[%1]: bad txid hex").arg(txIdx);
        return false;
    }

    // vout
    const QVariantList voutList = txMap.value(QStringLiteral("vout")).toList();
    out->vout.reserve(voutList.size());
    for (qsizetype voutIdx = 0; voutIdx < voutList.size(); ++voutIdx) {
        const QVariantMap voutMap = voutList.at(voutIdx).toMap();
        ParsedOutput po;

        bool nok = false;
        const auto n64 = voutMap.value(QStringLiteral("n")).toLongLong(&nok);
        if (!nok || n64 < 0 || uint64_t(n64) > kMaxOutN) {
            if (err) *err = QStringLiteral("tx[%1].vout[%2]: bad or out-of-range 'n' field")
                                .arg(txIdx).arg(voutIdx);
            return false;
        }
        po.n = uint32_t(n64);

        // scriptPubKey.hex can be empty for weird provably-unspendable outputs; treat
        // that as an empty-script (not an error). Absent scriptPubKey object IS an error.
        const QVariantMap spkMap = voutMap.value(QStringLiteral("scriptPubKey")).toMap();
        if (spkMap.isEmpty()) {
            if (err) *err = QStringLiteral("tx[%1].vout[%2]: missing scriptPubKey")
                                .arg(txIdx).arg(voutIdx);
            return false;
        }
        po.scriptPubKey = hexToBytes(spkMap.value(QStringLiteral("hex")).toString());
        out->vout.push_back(std::move(po));
    }

    // vin
    const QVariantList vinList = txMap.value(QStringLiteral("vin")).toList();
    out->vin.reserve(vinList.size());
    for (qsizetype vinIdx = 0; vinIdx < vinList.size(); ++vinIdx) {
        const QVariantMap vinMap = vinList.at(vinIdx).toMap();
        ParsedInput pi;

        // Coinbase detection: the `coinbase` field is only present on tx[0].vin[0]
        // (and even then only for real coinbases). Regular inputs have `txid` + `vout`.
        if (vinMap.contains(QStringLiteral("coinbase"))) {
            pi.coinbase = true;
            // prevoutScriptPubKey stays empty — coinbase has no previous output.
            out->vin.push_back(std::move(pi));
            continue;
        }

        // Regular input: must have a prevout object (v=3 guarantees this for non-coinbase).
        const QVariantMap prevoutMap = vinMap.value(QStringLiteral("prevout")).toMap();
        if (prevoutMap.isEmpty()) {
            if (err) *err = QStringLiteral("tx[%1].vin[%2]: missing prevout (bitcoind verbosity<3 or pruned?)")
                                .arg(txIdx).arg(vinIdx);
            return false;
        }
        const QVariantMap prevSpkMap = prevoutMap.value(QStringLiteral("scriptPubKey")).toMap();
        if (prevSpkMap.isEmpty()) {
            if (err) *err = QStringLiteral("tx[%1].vin[%2]: missing prevout.scriptPubKey")
                                .arg(txIdx).arg(vinIdx);
            return false;
        }
        pi.prevoutScriptPubKey = hexToBytes(prevSpkMap.value(QStringLiteral("hex")).toString());
        out->vin.push_back(std::move(pi));
    }

    return true;
}

} // anonymous namespace

bool parseGetBlockV3(const QVariantMap &response, ParsedBlock *out, QString *errorOut) {
    if (!out) {
        if (errorOut) *errorOut = QStringLiteral("parseGetBlockV3: out must not be null");
        return false;
    }
    *out = ParsedBlock{};

    // Block hash & height
    const QString hashHex = response.value(QStringLiteral("hash")).toString();
    out->blockHash = hexDisplayTo32ByteInternal(hashHex);
    if (out->blockHash.size() != 32) {
        if (errorOut) *errorOut = QStringLiteral("bad block 'hash' hex");
        return false;
    }

    bool hok = false;
    const auto h64 = response.value(QStringLiteral("height")).toLongLong(&hok);
    if (!hok || h64 < 0 || uint64_t(h64) > std::numeric_limits<uint32_t>::max()) {
        if (errorOut) *errorOut = QStringLiteral("missing or out-of-range block 'height'");
        return false;
    }
    out->height = uint32_t(h64);

    // Header reconstruction
    QString err;
    if (!reconstructHeader(response, &out->header, &err)) {
        if (errorOut) *errorOut = QStringLiteral("header reconstruction failed: %1").arg(err);
        return false;
    }

    // Transactions
    const QVariantList txList = response.value(QStringLiteral("tx")).toList();
    if (txList.isEmpty()) {
        if (errorOut) *errorOut = QStringLiteral("block has no transactions (or 'tx' field missing)");
        return false;
    }
    out->txs.reserve(txList.size());
    for (qsizetype i = 0; i < txList.size(); ++i) {
        const QVariantMap txMap = txList.at(i).toMap();
        ParsedTx ptx;
        QString txErr;
        if (!parseTx(txMap, size_t(i), &ptx, &txErr)) {
            if (errorOut) *errorOut = txErr;
            return false;
        }
        out->txs.push_back(std::move(ptx));
    }
    return true;
}

} // namespace BlockScanner
