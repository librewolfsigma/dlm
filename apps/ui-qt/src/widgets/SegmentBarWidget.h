#pragma once

#include "ipc/ProtocolTypes.h"

#include <QVector>
#include <QWidget>

class SegmentBarWidget : public QWidget {
    Q_OBJECT
public:
    explicit SegmentBarWidget(QWidget* parent = nullptr);
    void setData(std::optional<quint64> totalBytes, const QVector<SegmentSnapshot>& segments);

protected:
    void paintEvent(QPaintEvent* event) override;

private:
    std::optional<quint64> totalBytes_;
    QVector<SegmentSnapshot> segments_;
};
