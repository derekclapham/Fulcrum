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

/// `phase_c_progress_manifest.json` — durable side-manifest used to resume
/// `[C-HistoryIndexBuild]` mid-run after a hard crash, OOM kill, or operator
/// `docker stop`. See `enhancements/04-phase-c-resumability-design.md` §4.1
/// for the full schema rationale.
///
/// The manifest is rewritten atomically (QSaveFile + commit) on each
/// checkpoint cadence (default: every 1000 blocks OR every 5 min, whichever
/// fires first). It captures just enough state to:
///
///   * Resume the main scan from `last_completed_height + 1` rather than
///     restarting Phase C from the snapshot base.
///   * Validate at boot that the snapshot base + the last-completed block
///     hash are still on bitcoind's canonical chain. A reorg detected during
///     resume routes through the existing live-run reorg-recovery path
///     (shallow ≤ kReorgRecoveryDepthCap) or falls through to crash-wipe
///     (deeper).
///   * Disambiguate a resumable Fulcrum from a Fulcrum that was wiped between
///     checkpoint and restart — the run_id pairs the manifest with the
///     `fast_sync_sidecar` meta CF entry.
///
/// Written to `{datadir}/phase_c_progress_manifest.json`. Removed by
/// `performFastSyncCrashWipe` and at PHASE_C_READY (the live DB is
/// authoritative past that point).
namespace PhaseCProgressManifest {

constexpr quint32 kSchemaVersion = 1u;

/// In-memory representation. JSON keys mirror these field names verbatim.
struct Data {
    quint32 schemaVersion = kSchemaVersion;
    QString fastSyncRunId;             // UUID without braces, lower-case hex.

    // Snapshot identity — must match bitcoind's canonical chain at resume.
    quint32 snapshotBaseHeight = 0;
    QByteArray snapshotBaseHashHex;     // big-endian hex string

    // Inclusive range that has been written + committed to the DB.
    quint32 startHeight = 0;
    quint32 lastCompletedHeight = 0;
    QByteArray lastCompletedBlockHashHex; // canonical hash at lastCompletedHeight

    // Aggregates carried across the checkpoint so resume can re-establish
    // counters without re-reading the DB.
    quint64 cumulativeTxsWritten = 0;
    quint64 lastTxNumAssigned = 0;

    quint64 checkpointedAtUnix = 0;     // seconds since epoch UTC; diagnostic.

    // Writer-side configuration that affects on-disk layout. If a future
    // Fulcrum changes RocksDB tuning in a way that's incompatible with
    // mid-run resume, bump `rocksdbOptsVersion` and the resume path will
    // refuse stale manifests instead of corrupting state.
    quint32 inFlightDepth = 0;
    quint32 rocksdbOptsVersion = 1;
};

/// Atomic JSON write to `path` via `QSaveFile`. On any failure `*errorOut` is
/// set and the existing file at `path` is untouched. Schema is always written
/// at `kSchemaVersion`; older readers should refuse to load newer schemas.
bool write(const QString &path, const Data &data, QString *errorOut);

/// Read + validate a manifest. Returns false on missing file, schema mismatch,
/// JSON parse error, or any required-field absence. Any failure routes the
/// resume path through `performFastSyncCrashWipe` (treating "manifest missing
/// or invalid" as equivalent to "no resume state").
bool read(const QString &path, Data *out, QString *errorOut);

} // namespace PhaseCProgressManifest
