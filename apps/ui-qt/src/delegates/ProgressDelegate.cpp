#include "ProgressDelegate.h"
#include "models/JobTableModel.h"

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

    const bool dark = option.palette.base().color().lightness() < 128;
    const double ratio = index.data(JobTableModel::ProgressRatioRole).toDouble();
    const QString state = index.data(JobTableModel::RawStateRole).toString();
    const QString text = index.data(Qt::DisplayRole).toString();

    const QRect barRect = option.rect.adjusted(4, 4, -4, -4);
    painter->fillRect(barRect, dark ? QColor(QStringLiteral("#0D1316")) : QColor(QStringLiteral("#FFFFFF")));

    QColor fill(dark ? QStringLiteral("#2B94A6") : QStringLiteral("#1D7A8A"));      // sea-glass teal
    QColor crest(dark ? QStringLiteral("#9CE0E8") : QStringLiteral("#7ED1DC"));     // 1px sea-foam line
    if (state == QStringLiteral("completed")) {
        fill = QColor(dark ? QStringLiteral("#338A6A") : QStringLiteral("#246B52")); // channel green
        crest = QColor(QStringLiteral("#88CEB2"));
    } else if (state == QStringLiteral("paused") || state == QStringLiteral("queued")) {
        fill = QColor(dark ? QStringLiteral("#C9932B") : QStringLiteral("#B07B1E")); // lantern amber
        crest = QColor(QStringLiteral("#F0CE7F"));
    } else if (state == QStringLiteral("failed") || state == QStringLiteral("needs_browser_auth")) {
        fill = QColor(dark ? QStringLiteral("#C94943") : QStringLiteral("#A62C2B")); // port buoy red
        crest = QColor(QStringLiteral("#EB9A95"));
    }

    const int fillW = static_cast<int>(barRect.width() * qBound(0.0, ratio, 1.0));
    if (fillW > 0) {
        const QRect fillRect = (option.direction == Qt::RightToLeft)
                                   ? QRect(barRect.right() - fillW + 1, barRect.top(), fillW, barRect.height())
                                   : QRect(barRect.left(), barRect.top(), fillW, barRect.height());
        painter->fillRect(fillRect, fill);
        // Subtle 1px sea-foam crest along the top edge (zero blur, zero gradient slop).
        painter->fillRect(QRect(fillRect.left(), fillRect.top() + 1, fillRect.width(), 1), crest);
    }

    painter->setPen(dark ? QColor(QStringLiteral("#354851")) : QColor(QStringLiteral("#9BB0BA")));
    painter->drawRect(barRect.adjusted(0, 0, -1, -1));

    painter->setPen(ratio > 0.52 ? QColor(Qt::white) : option.palette.text().color());
    painter->drawText(barRect, Qt::AlignCenter, text);

    painter->restore();
}
