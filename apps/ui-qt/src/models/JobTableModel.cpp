#include "JobTableModel.h"
#include "i18n/LocaleManager.h"

JobTableModel::JobTableModel(QObject* parent) : QAbstractTableModel(parent) {}

int JobTableModel::rowCount(const QModelIndex& parent) const {
    return parent.isValid() ? 0 : rows_.size();
}

int JobTableModel::columnCount(const QModelIndex& parent) const {
    return parent.isValid() ? 0 : ColCount;
}

QVariant JobTableModel::headerData(int section, Qt::Orientation orientation, int role) const {
    if (orientation != Qt::Horizontal || role != Qt::DisplayRole) return {};
    const auto& loc = LocaleManager::instance();
    switch (section) {
    case ColFilename: return loc.t(QStringLiteral("col.filename"));
    case ColSize:     return loc.t(QStringLiteral("col.size"));
    case ColStatus:   return loc.t(QStringLiteral("col.status"));
    case ColProgress: return loc.t(QStringLiteral("col.progress"));
    case ColSpeed:    return loc.t(QStringLiteral("col.speed"));
    case ColEta:      return loc.t(QStringLiteral("col.eta"));
    case ColAdded:    return loc.t(QStringLiteral("col.added"));
    default:          return {};
    }
}

QVariant JobTableModel::data(const QModelIndex& index, int role) const {
    if (!index.isValid() || index.row() < 0 || index.row() >= rows_.size()) return {};
    const JobSummary& j = rows_.at(index.row());
    const auto& loc = LocaleManager::instance();

    if (role == JobIdRole) return j.id;
    if (role == ProgressRatioRole) return j.progressRatio();
    if (role == RawStateRole) return j.state;
    if (role == CategoryIdRole) return j.categoryId;
    if (role == QueueIdRole) return j.queueId;
    if (role == SearchRole) return j.filename + QChar('\n') + j.url;

    if (role == SortValueRole) {
        switch (index.column()) {
        case ColFilename: return j.filename.toLower();
        case ColSize:     return static_cast<qulonglong>(j.totalBytes.value_or(0));
        case ColStatus:   return j.state;
        case ColProgress: return j.progressRatio();
        case ColSpeed:    return static_cast<qulonglong>(j.speedBps);
        case ColEta:      return static_cast<qulonglong>(j.etaSeconds.value_or(UINT64_MAX));
        case ColAdded:    return j.createdAt;
        default:          return {};
        }
    }

    if (role == Qt::TextAlignmentRole) {
        switch (index.column()) {
        case ColSize:
        case ColSpeed:
        case ColEta:
        case ColAdded:
            return static_cast<int>(Qt::AlignVCenter | Qt::AlignTrailing);
        default:
            return static_cast<int>(Qt::AlignVCenter | Qt::AlignLeading);
        }
    }

    if (role == Qt::DisplayRole) {
        switch (index.column()) {
        case ColFilename:
            return bidiIsolate(j.filename);
        case ColSize:
            return j.totalBytes.has_value() ? formatBytes(*j.totalBytes)
                                            : loc.t(QStringLiteral("common.unknown"));
        case ColStatus:
            return loc.t(QStringLiteral("state.%1").arg(j.state));
        case ColProgress: {
            // Clamp the displayed percentage below 100% until the job is actually
            // complete: rounding used to show "100.0%" while bytes were still missing.
            const bool incomplete = j.totalBytes.has_value()
                    && j.downloadedBytes < *j.totalBytes
                    && j.state != QStringLiteral("completed");
            const double shown = incomplete ? qMin(j.progressRatio() * 100.0, 99.9)
                                            : j.progressRatio() * 100.0;
            return bidiIsolate(QStringLiteral("%1%").arg(shown, 0, 'f', 1));
        }
        case ColSpeed:
            return j.speedBps > 0 ? formatSpeed(j.speedBps) : QString();
        case ColEta:
            return formatEta(j.etaSeconds);
        case ColAdded:
            return j.createdAt > 0
                       ? bidiIsolate(QDateTime::fromSecsSinceEpoch(j.createdAt).toString(QStringLiteral("yyyy-MM-dd HH:mm")))
                       : QString();
        default:
            return {};
        }
    }

    return {};
}

void JobTableModel::setJobs(QVector<JobSummary> jobs) {
    beginResetModel();
    rows_ = std::move(jobs);
    rebuildIndex();
    endResetModel();
}

void JobTableModel::upsertJob(const JobSummary& job) {
    auto it = rowById_.find(job.id);
    if (it != rowById_.end()) {
        const int row = it.value();
        JobSummary merged = job;
        // P0: a full row refresh (built from the DB) carries no live segment
        // snapshots; keep the last known ones until the job is completed, or
        // the segment visualisation would blank out mid-download.
        if (merged.segments.isEmpty() && merged.state != QStringLiteral("completed")) {
            merged.segments = rows_[row].segments;
        }
        rows_[row] = std::move(merged);
        emit dataChanged(index(row, 0), index(row, ColCount - 1));
    } else {
        const int row = 0;
        beginInsertRows({}, row, row);
        rows_.prepend(job);
        rebuildIndex();
        endInsertRows();
    }
}

void JobTableModel::removeJob(const QString& jobId) {
    auto it = rowById_.find(jobId);
    if (it == rowById_.end()) return;
    const int row = it.value();
    beginRemoveRows({}, row, row);
    rows_.removeAt(row);
    rebuildIndex();
    endRemoveRows();
}

void JobTableModel::applyProgressBatch(const QJsonArray& updates) {
    for (const auto& val : updates) {
        const QJsonObject o = val.toObject();
        const QString id = o.value(QStringLiteral("id")).toString();
        auto it = rowById_.find(id);
        if (it == rowById_.end()) continue;

        const int row = it.value();
        JobSummary& j = rows_[row];
        j.state = o.value(QStringLiteral("state")).toString(j.state);
        j.downloadedBytes = static_cast<quint64>(o.value(QStringLiteral("downloaded_bytes")).toInteger());
        if (o.contains(QStringLiteral("total_bytes")) && !o.value(QStringLiteral("total_bytes")).isNull()) {
            j.totalBytes = static_cast<quint64>(o.value(QStringLiteral("total_bytes")).toInteger());
        }
        j.speedBps = static_cast<quint64>(o.value(QStringLiteral("speed_bps")).toInteger());
        if (o.contains(QStringLiteral("eta_seconds")) && !o.value(QStringLiteral("eta_seconds")).isNull()) {
            j.etaSeconds = static_cast<quint64>(o.value(QStringLiteral("eta_seconds")).toInteger());
        } else {
            j.etaSeconds.reset();
        }
        j.activeConnections = static_cast<quint8>(o.value(QStringLiteral("active_connections")).toInt(0));

        QVector<SegmentSnapshot> segs;
        const QJsonArray segArr = o.value(QStringLiteral("segments")).toArray();
        segs.reserve(segArr.size());
        for (const auto& sv : segArr) segs.append(SegmentSnapshot::fromJson(sv.toObject()));
        j.segments = std::move(segs);

        emit dataChanged(index(row, ColSize), index(row, ColEta));
    }
}

void JobTableModel::notifyLocaleChanged() {
    emit headerDataChanged(Qt::Horizontal, 0, ColCount - 1);
    if (!rows_.isEmpty()) {
        emit dataChanged(index(0, 0), index(rows_.size() - 1, ColCount - 1));
    }
}

std::optional<JobSummary> JobTableModel::jobAt(int row) const {
    if (row < 0 || row >= rows_.size()) return std::nullopt;
    return rows_.at(row);
}

std::optional<JobSummary> JobTableModel::jobById(const QString& id) const {
    auto it = rowById_.find(id);
    if (it == rowById_.end()) return std::nullopt;
    return rows_.at(it.value());
}

void JobTableModel::rebuildIndex() {
    rowById_.clear();
    rowById_.reserve(rows_.size());
    for (int i = 0; i < rows_.size(); ++i) rowById_.insert(rows_[i].id, i);
}

JobFilterProxy::JobFilterProxy(QObject* parent) : QSortFilterProxyModel(parent) {
    setSortRole(JobTableModel::SortValueRole);
    setDynamicSortFilter(true);
}

void JobFilterProxy::setScope(Scope scope, const QString& id) {
    scope_ = scope;
    scopeId_ = id;
    invalidateFilter();
}

void JobFilterProxy::setSearch(const QString& text) {
    const QString trimmed = text.trimmed();
    if (searchText_ == trimmed) return;
    searchText_ = trimmed;
    invalidateFilter();
}

bool JobFilterProxy::filterAcceptsRow(int sourceRow, const QModelIndex& sourceParent) const {
    const auto idx = sourceModel()->index(sourceRow, 0, sourceParent);
    const QString state = idx.data(JobTableModel::RawStateRole).toString();
    switch (scope_) {
    case Scope::All:        break;
    case Scope::Unfinished:
        if (state == QStringLiteral("completed") || state == QStringLiteral("cancelled")) return false;
        break;
    case Scope::Finished:
        if (state != QStringLiteral("completed")) return false;
        break;
    case Scope::Category:
        if (idx.data(JobTableModel::CategoryIdRole).toString() != scopeId_) return false;
        break;
    case Scope::Queue:
        if (idx.data(JobTableModel::QueueIdRole).toString() != scopeId_) return false;
        break;
    }

    if (!searchText_.isEmpty()) {
        const QString haystack = idx.data(JobTableModel::SearchRole).toString();
        if (!haystack.contains(searchText_, Qt::CaseInsensitive)) return false;
    }
    return true;
}

bool JobFilterProxy::lessThan(const QModelIndex& left, const QModelIndex& right) const {
    const QVariant l = left.data(JobTableModel::SortValueRole);
    const QVariant r = right.data(JobTableModel::SortValueRole);
    if (l.typeId() == QMetaType::QString) {
        return QString::localeAwareCompare(l.toString(), r.toString()) < 0;
    }
    if (l.typeId() == QMetaType::Double) return l.toDouble() < r.toDouble();
    if (l.typeId() == QMetaType::LongLong) return l.toLongLong() < r.toLongLong();
    return l.toULongLong() < r.toULongLong();
}
