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
#include "PhaseCProgressManifest.h"

#include <QFile>
#include <QJsonDocument>
#include <QJsonObject>
#include <QSaveFile>

namespace PhaseCProgressManifest {

bool write(const QString &path, const Data &data, QString *errorOut)
{
    QJsonObject writerCfg;
    writerCfg.insert("in_flight_depth", qint64(data.inFlightDepth));
    writerCfg.insert("rocksdb_opts_version", qint64(data.rocksdbOptsVersion));

    QJsonObject obj;
    obj.insert("schema_version", qint64(data.schemaVersion));
    obj.insert("fast_sync_run_id", data.fastSyncRunId);
    obj.insert("snapshot_base_height", qint64(data.snapshotBaseHeight));
    obj.insert("snapshot_base_hash", QString::fromLatin1(data.snapshotBaseHashHex));
    obj.insert("start_height", qint64(data.startHeight));
    obj.insert("last_completed_height", qint64(data.lastCompletedHeight));
    obj.insert("last_completed_block_hash", QString::fromLatin1(data.lastCompletedBlockHashHex));
    obj.insert("cumulative_txs_written", qint64(data.cumulativeTxsWritten));
    obj.insert("last_txnum_assigned", qint64(data.lastTxNumAssigned));
    obj.insert("checkpointed_at_unix", qint64(data.checkpointedAtUnix));
    obj.insert("writer_config", writerCfg);

    const auto json = QJsonDocument(obj).toJson(QJsonDocument::Indented);

    QSaveFile sf(path);
    if (!sf.open(QIODevice::WriteOnly | QIODevice::Text)) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::write: cannot open %1: %2")
                                      .arg(path).arg(sf.errorString());
        return false;
    }
    if (sf.write(json) != json.size() || !sf.commit()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::write: commit failed for %1: %2")
                                      .arg(path).arg(sf.errorString());
        return false;
    }
    return true;
}

bool read(const QString &path, Data *out, QString *errorOut)
{
    if (!out) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: null output pointer");
        return false;
    }

    QFile f(path);
    if (!f.exists()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 does not exist").arg(path);
        return false;
    }
    if (!f.open(QIODevice::ReadOnly | QIODevice::Text)) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: cannot open %1: %2")
                                      .arg(path).arg(f.errorString());
        return false;
    }
    const QByteArray bytes = f.readAll();

    QJsonParseError parseErr{};
    const auto doc = QJsonDocument::fromJson(bytes, &parseErr);
    if (parseErr.error != QJsonParseError::NoError || !doc.isObject()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 JSON parse error: %2")
                                      .arg(path).arg(parseErr.errorString());
        return false;
    }
    const QJsonObject obj = doc.object();

    auto requireString = [&](const char *key, QString *dst) -> bool {
        const auto v = obj.value(QString::fromLatin1(key));
        if (!v.isString()) {
            if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 missing or non-string field '%2'")
                                          .arg(path).arg(QString::fromLatin1(key));
            return false;
        }
        *dst = v.toString();
        return true;
    };
    auto requireInt = [&](const char *key, qint64 *dst) -> bool {
        const auto v = obj.value(QString::fromLatin1(key));
        if (!v.isDouble()) {
            if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 missing or non-numeric field '%2'")
                                          .arg(path).arg(QString::fromLatin1(key));
            return false;
        }
        *dst = qint64(v.toDouble());
        return true;
    };

    qint64 schemaVer = 0;
    if (!requireInt("schema_version", &schemaVer)) return false;
    if (schemaVer != qint64(kSchemaVersion)) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 schema_version=%2 (this binary supports %3)")
                                      .arg(path).arg(schemaVer).arg(kSchemaVersion);
        return false;
    }

    QString runId, baseHash, lastHash;
    if (!requireString("fast_sync_run_id", &runId)) return false;
    if (!requireString("snapshot_base_hash", &baseHash)) return false;
    if (!requireString("last_completed_block_hash", &lastHash)) return false;

    qint64 baseHeight = 0, startH = 0, lastH = 0, cumTxs = 0, lastTxNum = 0, ts = 0;
    if (!requireInt("snapshot_base_height", &baseHeight)) return false;
    if (!requireInt("start_height", &startH)) return false;
    if (!requireInt("last_completed_height", &lastH)) return false;
    if (!requireInt("cumulative_txs_written", &cumTxs)) return false;
    if (!requireInt("last_txnum_assigned", &lastTxNum)) return false;
    if (!requireInt("checkpointed_at_unix", &ts)) return false;

    const auto cfgVal = obj.value(QStringLiteral("writer_config"));
    if (!cfgVal.isObject()) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 missing writer_config object").arg(path);
        return false;
    }
    const auto cfg = cfgVal.toObject();
    qint64 inFlight = 0, optsVer = 0;
    if (!cfg.contains(QStringLiteral("in_flight_depth")) || !cfg.contains(QStringLiteral("rocksdb_opts_version"))) {
        if (errorOut) *errorOut = QStringLiteral("PhaseCProgressManifest::read: %1 writer_config missing required keys").arg(path);
        return false;
    }
    inFlight = qint64(cfg.value(QStringLiteral("in_flight_depth")).toDouble());
    optsVer = qint64(cfg.value(QStringLiteral("rocksdb_opts_version")).toDouble());

    out->schemaVersion = quint32(schemaVer);
    out->fastSyncRunId = runId;
    out->snapshotBaseHeight = quint32(baseHeight);
    out->snapshotBaseHashHex = baseHash.toLatin1();
    out->startHeight = quint32(startH);
    out->lastCompletedHeight = quint32(lastH);
    out->lastCompletedBlockHashHex = lastHash.toLatin1();
    out->cumulativeTxsWritten = quint64(cumTxs);
    out->lastTxNumAssigned = quint64(lastTxNum);
    out->checkpointedAtUnix = quint64(ts);
    out->inFlightDepth = quint32(inFlight);
    out->rocksdbOptsVersion = quint32(optsVer);
    return true;
}

} // namespace PhaseCProgressManifest
