#pragma once

#include <QStyledItemDelegate>

class BidiTextDelegate : public QStyledItemDelegate {
    Q_OBJECT
public:
    explicit BidiTextDelegate(QObject* parent = nullptr);
    void paint(QPainter* painter, const QStyleOptionViewItem& option, const QModelIndex& index) const override;
};
