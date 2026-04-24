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
#include <QString>
#include <QVariantMap>

#include <cstdint>
#include <vector>

/// Parses Bitcoin Core's `getblock <hash> 3` JSON response into a flat structure
/// suitable for PhaseC-HistoryIndexBuild's main scan (see `enhancements/01-snapshot-fast-sync-spec.md`).
///
/// Why a dedicated parser: Fulcrum's existing block-ingest pipeline (`BlockProc`) takes
/// raw-hex blocks via `getblock <hash> 0` and parses them with the vendored Bitcoin
/// deserializer. That path has no notion of per-input `prevout` scriptPubKey, because
/// raw blocks don't carry that data — Fulcrum normally resolves prevouts against its
/// own `utxoset` CF in `addBlock()`. PhaseC-HistoryIndexBuild bypasses the utxoset lookup by asking
/// bitcoind (v25+) to include prevouts inline via verbosity=3, so we need a parser
/// that works against the JSON shape, not raw hex.
///
/// Why not just reuse `PreProcessedBlock`: that type is tightly coupled to the raw-hex
/// pipeline (it carries `bitcoin::CBlockHeader`, tokens, etc.) and its `hashXAggregated`
/// only covers inputs whose prevout happened to be in the same block. Our consumer
/// needs a clean single-block data structure that carries resolved input hashes for
/// ALL inputs, coinbase excluded.
///
/// ---
/// JSON shape we rely on (Bitcoin Core v25+ `getblock <hash> 3` response):
///
///   { "hash": "<hex, big-endian display order>",
///     "height": <u32>,
///     "version": <u32>,
///     "versionHex": "<hex>",
///     "previousblockhash": "<hex>",
///     "merkleroot": "<hex>",
///     "time": <u32>,
///     "nonce": <u32>,
///     "bits": "<hex u32, big-endian display>",
///     "tx": [
///       { "txid": "<hex>",
///         "vin": [
///           // coinbase (tx[0].vin[0] only):
///           { "coinbase": "<hex>", "sequence": <u32> },
///           // regular:
///           { "txid": "<hex>", "vout": <u32>, "sequence": <u32>,
///             "scriptSig": { "hex": "<hex>", ... },
///             "prevout": {
///               "generated": <bool>,
///               "height": <u32>,
///               "value": <decimal BTC>,
///               "scriptPubKey": { "hex": "<hex>", "asm": "...", "type": "...", ... }
///             }
///           }
///         ],
///         "vout": [
///           { "n": <u32>, "value": <decimal BTC>,
///             "scriptPubKey": { "hex": "<hex>", ... } }
///         ]
///       }
///     ]
///   }
///
/// The only fields this parser consumes are those needed by PhaseC-HistoryIndexBuild:
///   - block header fields (version, previousblockhash, merkleroot, time, bits, nonce)
///     for 80-byte header reconstruction
///   - per-tx: txid, vout[].n + scriptPubKey.hex, vin[].prevout.scriptPubKey.hex
///     (or the coinbase marker)
///
/// Everything else (asm, type, addresses, sequence, scriptSig, witness) is ignored.
/// Ignoring these fields — rather than validating their presence — is intentional:
/// it shields us from minor schema shifts across Bitcoin Core versions.
namespace BlockScanner {

/// Reconstructed 80-byte block header serialized in internal byte order
/// (ready to write verbatim into the `headers` CF). Callers should treat the bytes
/// as opaque; any downstream check that cares about header validity should use
/// the existing `BTC::HeaderVerifier`.
struct BlockHeaderBytes {
    QByteArray bytes; ///< always 80 bytes on success
};

/// A single output within a transaction.
struct ParsedOutput {
    /// Output index `n` from the JSON. Must fit in 24 bits per Fulcrum's TXO encoding
    /// (CompactTXO is a 9-byte packed struct; outN max ~16.7M). Values beyond that are
    /// rejected with a parse error — today no real tx approaches this limit.
    uint32_t n = 0;
    /// Raw scriptPubKey bytes decoded from the hex string. May be empty for `OP_RETURN`
    /// outputs that bitcoind emits with `hex` = "" (doesn't happen in practice, but we
    /// handle it defensively).
    QByteArray scriptPubKey;
};

/// A single input within a transaction.
struct ParsedInput {
    /// True if this input is the coinbase (tx 0, input 0). Coinbase inputs have no
    /// resolved prevout; `prevoutScriptPubKey` will be empty.
    bool coinbase = false;
    /// Raw prevout scriptPubKey bytes (internal order, NOT hex). Empty for coinbase.
    /// For non-coinbase inputs, this is the script from the v=3 `prevout.scriptPubKey.hex`
    /// field — bitcoind resolves it from its own undo data.
    QByteArray prevoutScriptPubKey;
};

/// A single transaction within a parsed block.
struct ParsedTx {
    /// 32-byte txid in INTERNAL byte order (reversed from the JSON's display-hex).
    /// This matches Fulcrum's `TxHash` convention used everywhere in Storage.
    QByteArray txid;
    std::vector<ParsedOutput> vout;
    std::vector<ParsedInput> vin;
};

/// A parsed block, ready for PhaseC-HistoryIndexBuild's write side to consume.
struct ParsedBlock {
    /// Block height as reported by bitcoind. Callers should cross-check against the
    /// height they asked for — a mismatch indicates a reorg between `getblockhash`
    /// and `getblock` calls.
    uint32_t height = 0;
    /// Reconstructed 80-byte header (version || prevhash || merkleroot || time || bits || nonce),
    /// in internal byte order. Callers write this verbatim to the `headers` CF.
    QByteArray header;
    /// 32-byte block hash in internal byte order (reversed from the JSON's "hash" field).
    /// Used for cross-checking and for hash-based indexes like `blkhash→height` if we
    /// ever add one.
    QByteArray blockHash;
    /// Transactions in on-wire order. `txs[0]` is always the coinbase.
    std::vector<ParsedTx> txs;
};

/// Parse a getblock-v=3 response (as delivered by BitcoinDMgr, already deserialized
/// into a QVariantMap) into our flat struct.
///
/// Returns true on success; false on malformed input, unexpected schema shape, or
/// values that don't fit our invariants (e.g. outN > 24 bits). On false, `*errorOut`
/// (if non-null) describes the first problem encountered and `*out` contents are
/// undefined — callers must not consume them.
///
/// This is a pure function — no I/O, no state — so it's trivially unit-testable
/// against synthetic QVariantMaps.
bool parseGetBlockV3(const QVariantMap &response, ParsedBlock *out, QString *errorOut);

} // namespace BlockScanner
