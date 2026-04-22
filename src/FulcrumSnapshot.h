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

#include <cstddef>
#include <cstdint>
#include <memory>

class QIODevice;

namespace FulcrumSnapshot {

// -----------------------------------------------------------------------------
// Fulcrum Snapshot File Format (FSSS)
// -----------------------------------------------------------------------------
//
// A simple, stable binary format for serializing a UTXO set at a specific
// blockchain height. Designed to be trivial to produce and parse, allowing a
// bulk-load path that bypasses the sequential block replay done by Phase C.
//
// A separate utility (see docs/snapshot-tools/ — not yet built) converts
// Bitcoin Core's native `dumptxoutset` output into this format. That conversion
// is kept out of Fulcrum itself so the core sync path does not need to know
// about Bitcoin Core's Coin compressor, which depends on vendoring code that
// Fulcrum does not currently ship.
//
// Layout:
//
//     ┌─────────────────────────────────────────────────────────────────┐
//     │ Header (52 bytes)                                                │
//     │   magic[4]     = "FSSS"                                          │
//     │   version[1]   = 0x01                                            │
//     │   flags[1]     = reserved (0)                                    │
//     │   reserved[2]  = 0                                               │
//     │   blockHash[32]                                                  │
//     │   blockHeight[4]  (LE uint32)                                    │
//     │   utxoCount[8]    (LE uint64)                                    │
//     ├─────────────────────────────────────────────────────────────────┤
//     │ Entries (repeat utxoCount times)                                 │
//     │   txHash[32]                                                     │
//     │   outN[4]        (LE uint32)                                     │
//     │   amount[8]      (LE int64, satoshis)                            │
//     │   height[4]      (LE uint32; top bit = isCoinbase flag)          │
//     │   scriptLen[4]   (LE uint32, bounded to kMaxScriptLen)           │
//     │   script[scriptLen]                                              │
//     ├─────────────────────────────────────────────────────────────────┤
//     │ Footer                                                           │
//     │   crc32[4]       (LE uint32; CRC-32 of header + all entries)     │
//     └─────────────────────────────────────────────────────────────────┘
//
// Endianness: all multi-byte numeric fields are little-endian, matching the
// rest of Fulcrum's on-disk serialization conventions.

inline constexpr std::size_t kMagicLen = 4;
inline constexpr char kMagic[kMagicLen] = {'F', 'S', 'S', 'S'};

inline constexpr std::uint8_t kFormatVersion = 0x01;

inline constexpr std::size_t kHashLen = 32;

// Bounded to avoid pathological memory allocation on a corrupt file. Real-world
// Bitcoin scriptPubKey lengths are typically a few dozen bytes; we cap at 10 KB
// which is well above any plausible UTXO output script.
inline constexpr std::uint32_t kMaxScriptLen = 10000;

// The high bit of the entry's `height` field carries the is_coinbase flag.
inline constexpr std::uint32_t kCoinbaseFlagBit = 0x80000000u;
inline constexpr std::uint32_t kHeightMask       = 0x7fffffffu;

// Total bytes in the header layout above. Useful for seek math and validation.
inline constexpr std::size_t kHeaderSize = kMagicLen + 1 /*version*/ + 1 /*flags*/
                                         + 2 /*reserved*/ + kHashLen + 4 /*height*/
                                         + 8 /*utxoCount*/;

inline constexpr std::size_t kFooterSize = 4; // CRC-32

// Decoded header of a snapshot file.
struct Header {
    std::uint8_t version = 0;
    std::uint8_t flags = 0;
    QByteArray blockHash;        // exactly kHashLen bytes when valid
    std::uint32_t blockHeight = 0;
    std::uint64_t utxoCount = 0;
};

// One UTXO entry.
struct Entry {
    QByteArray txHash;           // exactly kHashLen bytes
    std::uint32_t outN = 0;
    std::int64_t amount = 0;     // satoshis
    std::uint32_t height = 0;    // block height the UTXO was created in
    bool isCoinbase = false;
    QByteArray scriptPubKey;     // raw bytes; hashX is derived downstream
};

// -----------------------------------------------------------------------------
// Reader
//
// Streaming parser. Constructs over a QIODevice opened for reading. Does not
// take ownership; caller is responsible for keeping the device alive and for
// closing it.
//
// Typical usage:
//
//     QFile file(path);
//     if (!file.open(QIODevice::ReadOnly)) { ... }
//     Reader reader(&file);
//     Header hdr; QString err;
//     if (!reader.readHeader(&hdr, &err)) { ... }
//     Entry entry;
//     while (reader.nextEntry(&entry, &err)) { ... }
//     if (reader.hasError()) { ... }
//     if (!reader.verifyFooter(&err)) { ... }
//
// The reader accumulates a running CRC-32 of all header + entry bytes so that
// the footer CRC can be validated after the last entry is read. Any read
// beyond EOF or any schema violation produces a descriptive error message.
// -----------------------------------------------------------------------------

class Reader {
public:
    explicit Reader(QIODevice *dev) noexcept;
    ~Reader();

    Reader(const Reader &) = delete;
    Reader & operator=(const Reader &) = delete;
    Reader(Reader &&) = delete;
    Reader & operator=(Reader &&) = delete;

    /// Reads and validates the header. Returns false on I/O error, truncation,
    /// bad magic, or unsupported version. On error, `*err` is populated with a
    /// descriptive message.
    bool readHeader(Header *out, QString *err);

    /// Reads the next entry. Returns true on success, false at EOF (with
    /// `*err` unset) or on error (with `*err` populated).
    /// Must be called only after a successful readHeader(). Will return false
    /// with an error if called before header was read.
    bool nextEntry(Entry *out, QString *err);

    /// After all entries have been read, validates the trailing CRC-32
    /// footer against the running CRC accumulated over the header and all
    /// entries. Returns false on I/O error or CRC mismatch.
    bool verifyFooter(QString *err);

    /// Number of entries successfully returned by nextEntry() so far.
    std::uint64_t entriesRead() const noexcept { return m_entriesRead; }

    /// Total entries declared in the header (0 before header is read).
    std::uint64_t expectedEntries() const noexcept { return m_header.utxoCount; }

    /// Has a non-recoverable error occurred?
    bool hasError() const noexcept { return m_hasError; }

private:
    struct Impl;
    std::unique_ptr<Impl> m_impl;

    Header m_header;
    std::uint64_t m_entriesRead = 0;
    bool m_headerRead = false;
    bool m_hasError = false;
};

// -----------------------------------------------------------------------------
// Writer
//
// Produces snapshot files in the format above. Used primarily for test
// fixtures — production snapshot files come from an external converter utility
// operating on Bitcoin Core's `dumptxoutset` output.
//
// Typical usage:
//
//     QFile file(path);
//     file.open(QIODevice::WriteOnly | QIODevice::Truncate);
//     Writer writer(&file);
//     writer.writeHeader(header);
//     for (...) { writer.writeEntry(entry); }
//     writer.finalize();
//
// The writer tracks utxoCount against the declared header count and will refuse
// to finalize if they disagree.
// -----------------------------------------------------------------------------

class Writer {
public:
    explicit Writer(QIODevice *dev) noexcept;
    ~Writer();

    Writer(const Writer &) = delete;
    Writer & operator=(const Writer &) = delete;
    Writer(Writer &&) = delete;
    Writer & operator=(Writer &&) = delete;

    /// Writes the header block. Must be called exactly once before any entries.
    bool writeHeader(const Header &hdr, QString *err);

    /// Writes a single entry. Order is preserved as written.
    bool writeEntry(const Entry &entry, QString *err);

    /// Writes the CRC-32 footer. Refuses if the number of entries written
    /// disagrees with the header's declared utxoCount.
    bool finalize(QString *err);

    /// Bytes successfully written so far (excluding not-yet-flushed buffer
    /// content in the underlying device).
    std::uint64_t bytesWritten() const noexcept { return m_bytesWritten; }

private:
    struct Impl;
    std::unique_ptr<Impl> m_impl;

    std::uint64_t m_entriesDeclared = 0;
    std::uint64_t m_entriesWritten = 0;
    std::uint64_t m_bytesWritten = 0;
    bool m_headerWritten = false;
    bool m_finalized = false;
};

} // namespace FulcrumSnapshot
