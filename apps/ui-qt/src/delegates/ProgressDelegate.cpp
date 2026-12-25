#include "ProgressDelegate.h"
#include "models/JobTableModel.h"

#include <QApplication>
#include <QPainter>

ProgressDelegate::ProgressDelegate(QObject* parent) : QStyledItemDelegate(parent) {}

void ProgressDelegate::paint(QPainter* painter, const QStyleOptionViewItem& option, const QModelIndex& index) const {
    painter->save();

    if (option.state & QStyle::State_Selected) {
        painter->fillRect(option.rect, option.palette.highlight());
    } else if (option.features & QStyleOptionViewItem::Alternate) {
        painter->fillRect(option.rect, option.palette.alternateBase());
    } else {
        painter->fillRect(option.rect, option.palette.base());
    }

    const double ratio = index.data(JobTableModel::ProgressRatioRole).toDouble();
    const QString state = index.data(JobTableModel::RawStateRole).toString();
    const QString text = index.data(Qt::DisplayRole).toString();

    const QRect barRect = option.rect.adjusted(4, 4, -4, -4);
    painter->fillRect(barRect, option.palette.base());

    QColor fill(QStringLiteral("#2A7D4F")); // crisp classic green
    if (state == QStringLiteral("paused") || state == QStringLiteral("queued")) {
        fill = QColor(QStringLiteral("#B8860B"));
    } else if (state == QStringLiteral("failed") || state == QStringLiteral("needs_browser_auth")) {
        fill = QColor(QStringLiteral("#B42318"));
    }

    const int fillW = static_cast<int>(barRect.width() * qBound(0.0, ratio, 1.0));
    if (fillW > 0) {
        const QRect fillRect = (option.direction == Qt::RightToLeft)
                                   ? QRect(barRect.right() - fillW + 1, barRect.top(), fillW, barRect.height())
                                   : QRect(barRect.left(), barRect.top(), fillW, barRect.height());
        painter->fillRect(fillRect, fill);
    }

    painter->setPen(QColor(QStringLiteral("#8E95A0")));
    painter->drawRect(barRect.adjusted(0, 0, -1, -1));

    painter->setPen(ratio > 0.55 ? QColor(Qt::white) : option.palette.text().color());
    painter->drawText(barRect, Qt::AlignCenter, text);

    painter->restore();
}
