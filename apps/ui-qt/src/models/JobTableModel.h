#pragma once

#include "ipc/ProtocolTypes.h"

#include <QAbstractTableModel>
#include <QHash>
#include <QSortFilterProxyModel>

class JobTableModel : public QAbstractTableModel {
    Q_OBJECT
public:
    enum Column {
        ColFilename = 0,
        ColSize,
        ColStatus,
        ColProgress,
        ColSpeed,
        ColEta,
        ColAdded,
        ColCount
    };

    enum Role {
        JobIdRole = Qt::UserRole + 1,
        ProgressRatioRole,
        RawStateRole,
        SortValueRole,
        CategoryIdRole,
        QueueIdRole,
        // Raw (non-bidi-isolated) filename + url haystack used by the filter
        // proxy so live search matches URLs too.
        SearchRole
    };

    explicit JobTableModel(QObject* parent = nullptr);

    int rowCount(const QModelIndex& parent = {}) const override;
    int columnCount(const QModelIndex& parent = {}) const override;
    QVariant data(const QModelIndex& index, int role = Qt::DisplayRole) const override;
    QVariant headerData(int section, Qt::Orientation orientation, int role = Qt::DisplayRole) const override;

    void setJobs(QVector<JobSummary> jobs);
    void upsertJob(const JobSummary& job);
    void removeJob(const QString& jobId);
    void applyProgressBatch(const QJsonArray& updates);
    void notifyLocaleChanged();

    std::optional<JobSummary> jobAt(int row) const;
    std::optional<JobSummary> jobById(const QString& id) const;

private:
    void rebuildIndex();
    QVector<JobSummary> rows_;
    QHash<QString, int> rowById_;
};

class JobFilterProxy : public QSortFilterProxyModel {
    Q_OBJECT
public:
    enum class Scope { All, Unfinished, Finished, Category, Queue };

    explicit JobFilterProxy(QObject* parent = nullptr);
    void setScope(Scope scope, const QString& id = {});
    /// Case-insensitive filename substring filter; AND-ed with the scope.
    void setSearch(const QString& text);

protected:
    bool filterAcceptsRow(int sourceRow, const QModelIndex& sourceParent) const override;
    bool lessThan(const QModelIndex& left, const QModelIndex& right) const override;

private:
    Scope scope_ = Scope::All;
    QString scopeId_;
    QString searchText_;
};
