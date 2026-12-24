#pragma once

#include <QDateTime>
#include <QJsonArray>
#include <QJsonObject>
#include <QString>
#include <QVector>
#include <cstdint>
#include <optional>

constexpr quint32 kDlmProtocolVersion = 1;
constexpr quint32 kMaxIpcFrameBytes = 16u * 1024u * 1024u;

inline QString bidiIsolate(const QString& s) {
    if (s.isEmpty()) return s;
    return QChar(0x2068) + s + QChar(0x2069); // Unicode FSI ... PDI
}

inline QString formatBytes(quint64 bytes) {
    static const char* kUnits[] = {"B", "KB", "MB", "GB", "TB"};
    double v = static_cast<double>(bytes);
    int u = 0;
    while (v >= 1024.0 && u < 4) {
        v /= 1024.0;
        ++u;
    }
    if (u == 0) return bidiIsolate(QStringLiteral("%1 B").arg(bytes));
    return bidiIsolate(QStringLiteral("%1 %2").arg(QString::number(v, 'f', 2), QLatin1String(kUnits[u])));
}

inline QString formatSpeed(quint64 bps) {
    return bidiIsolate(formatBytes(bps).remove(QChar(0x2068)).remove(QChar(0x2069)) + QStringLiteral("/s"));
}

inline QString formatEta(std::optional<quint64> secs) {
    if (!secs.has_value()) return QString();
    const quint64 s = *secs;
    const quint64 h = s / 3600;
    const quint64 m = (s % 3600) / 60;
    const quint64 rem = s % 60;
    if (h > 0) {
        return bidiIsolate(QStringLiteral("%1h %2m").arg(h).arg(m, 2, 10, QLatin1Char('0')));
    }
    if (m > 0) {
        return bidiIsolate(QStringLiteral("%1m %2s").arg(m).arg(rem, 2, 10, QLatin1Char('0')));
    }
    return bidiIsolate(QStringLiteral("%1s").arg(rem));
}

struct SegmentSnapshot {
    quint32 index = 0;
    quint64 startByte = 0;
    std::optional<quint64> endByte;
    quint64 flushedByte = 0;

    static SegmentSnapshot fromJson(const QJsonObject& o) {
        SegmentSnapshot s;
        s.index = static_cast<quint32>(o.value(QStringLiteral("index")).toDouble(0));
        s.startByte = static_cast<quint64>(o.value(QStringLiteral("start_byte")).toDouble(0));
        if (!o.value(QStringLiteral("end_byte")).isNull() && o.contains(QStringLiteral("end_byte"))) {
            s.endByte = static_cast<quint64>(o.value(QStringLiteral("end_byte")).toDouble(0));
        }
        s.flushedByte = static_cast<quint64>(o.value(QStringLiteral("flushed_byte")).toDouble(0));
        return s;
    }
};

struct JobSummary {
    QString id;
    QString url;
    QString filename;
    QString saveDir;
    QString categoryId;
    QString queueId;
    QString state;
    std::optional<quint64> totalBytes;
    quint64 downloadedBytes = 0;
    bool supportsRanges = false;
    quint8 maxConnections = 8;
    quint64 speedBps = 0;
    std::optional<quint64> etaSeconds;
    quint8 activeConnections = 0;
    QString errorDetail;
    qint64 createdAt = 0;
    QVector<SegmentSnapshot> segments;

    double progressRatio() const {
        if (!totalBytes.has_value() || *totalBytes == 0) {
            return state == QStringLiteral("completed") ? 1.0 : 0.0;
        }
        return qBound(0.0, static_cast<double>(downloadedBytes) / static_cast<double>(*totalBytes), 1.0);
    }

    static JobSummary fromJson(const QJsonObject& o) {
        JobSummary j;
        j.id = o.value(QStringLiteral("id")).toString();
        j.url = o.value(QStringLiteral("url")).toString();
        j.filename = o.value(QStringLiteral("filename")).toString();
        j.saveDir = o.value(QStringLiteral("save_dir")).toString();
        j.categoryId = o.value(QStringLiteral("category_id")).toString();
        j.queueId = o.value(QStringLiteral("queue_id")).toString();
        j.state = o.value(QStringLiteral("state")).toString();
        if (o.contains(QStringLiteral("total_bytes")) && !o.value(QStringLiteral("total_bytes")).isNull()) {
            j.totalBytes = static_cast<quint64>(o.value(QStringLiteral("total_bytes")).toDouble(0));
        }
        j.downloadedBytes = static_cast<quint64>(o.value(QStringLiteral("downloaded_bytes")).toDouble(0));
        j.supportsRanges = o.value(QStringLiteral("supports_ranges")).toBool(false);
        j.maxConnections = static_cast<quint8>(o.value(QStringLiteral("max_connections")).toInt(8));
        j.speedBps = static_cast<quint64>(o.value(QStringLiteral("speed_bps")).toDouble(0));
        if (o.contains(QStringLiteral("eta_seconds")) && !o.value(QStringLiteral("eta_seconds")).isNull()) {
            j.etaSeconds = static_cast<quint64>(o.value(QStringLiteral("eta_seconds")).toDouble(0));
        }
        j.activeConnections = static_cast<quint8>(o.value(QStringLiteral("active_connections")).toInt(0));
        j.errorDetail = o.value(QStringLiteral("error_detail")).toString();
        j.createdAt = static_cast<qint64>(o.value(QStringLiteral("created_at")).toDouble(0));
        return j;
    }
};
