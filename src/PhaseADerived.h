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
#include <QtGlobal>

#include <cstdint>
#include <vector>

/// `phase_a_derived.bin` — compact on-disk cache of the two per-height tables that
/// `[C-HistoryIndexBuild]` needs at startup: the `(height → txNum0)` prefix-sum and
/// the per-height block-hash vector. Both tables are derivable from the `.paseg`
/// segment files by full scan (see `PhaseASegmentReader::buildTxNum0PrefixSum`),
/// but rebuilding them takes minutes on mainnet and requires the `.paseg` files
/// to still exist.
///
/// Writing this artefact at `PHASE_A_READY` decouples Phase C's dependency on
/// `.paseg` files from the `.paseg` lifecycle:
///
///   * `[C-HistoryIndexBuild]` startup becomes a one-file load (~36 MiB on
///     mainnet) instead of a multi-file scan.
///   * `.paseg` segments become safe to delete at `PHASE_B_READY` rather than
///     `PHASE_C_READY`. Phase B is their last remaining consumer; Phase C reads
///     from the derived artefact instead.
///   * Mid-`[C-HistoryIndexBuild]` resume (see `enhancements/04-phase-c-
///     resumability-design.md`) works even on a datadir where `.paseg` has been
///     manually deleted to free disk — the derived data is the authoritative
///     source.
///
/// File layout (little-endian on disk):
///
///     offset  size  name
///     -----------------------------------------------------------------
///     0       4     magic             "PAD1"
///     4       4     schema_version    = kSchemaVersion (1)
///     8       4     end_height        inclusive upper bound of entries
///     12      4     reserved          0
///     16      8     total_tx_count    cumulative tx count across [0, end_height]
///     24      8     payload_size      (end_height + 1) * (8 + 32)
///     32      ...   payload           [end_height+1] × u64 txNum0, then
///                                     [end_height+1] × 32-byte block hashes
///     ...     4     crc32             IEEE CRC32 over bytes [0, payload_end)
///
/// Writes are atomic: we stage under `<path>.tmp` via `QSaveFile` and commit on
/// success. Readers fully validate the header magic, schema version, internal
/// size consistency, and CRC before returning data; any failure returns false
/// with a descriptive `*errorOut`.
namespace PhaseADerived {

constexpr quint32 kSchemaVersion = 1u;

/// Four-byte on-disk file magic (little-endian "PAD1").
constexpr char kMagic[4] = {'P', 'A', 'D', '1'};

/// Struct-ified result of a successful `read()`. Also used as the input to
/// `write()`. `txNum0ByHeight` and `blockHashByHeight` both have size
/// `endHeight + 1`; entry `h` covers block height `h`.
struct DerivedData {
    quint32 endHeight = 0;             // inclusive
    quint64 totalTxCount = 0;          // cumulative across [0, endHeight]
    std::vector<quint64> txNum0ByHeight;     // size = endHeight + 1
    std::vector<QByteArray> blockHashByHeight; // size = endHeight + 1, each 32 bytes (BE display form)
};

/// Atomically write `data` to `path` (via `QSaveFile`). Returns true on success.
/// On failure `*errorOut` is set and the existing file at `path` (if any) is
/// left untouched.
///
/// Preconditions: `data.txNum0ByHeight.size() == data.endHeight + 1`, same for
/// `blockHashByHeight`, every hash entry is exactly 32 bytes. Violations are
/// detected and surfaced via `*errorOut` without any I/O.
bool write(const QString &path, const DerivedData &data, QString *errorOut);

/// Read and fully validate a derived file at `path`. On success `*out` is
/// populated with the parsed data. On any failure (missing file, magic
/// mismatch, schema newer than this binary understands, size inconsistency,
/// CRC mismatch, truncation) returns false with a descriptive `*errorOut` and
/// leaves `*out` in an unspecified state.
///
/// A false return from this function is the signal to fall back to `.paseg`
/// scan (compat with datadirs produced by older Fulcrum versions) OR to fall
/// through to `performFastSyncCrashWipe` (during resume validation — the
/// derived file is a load-bearing invariant for resume).
bool read(const QString &path, DerivedData *out, QString *errorOut);

} // namespace PhaseADerived
