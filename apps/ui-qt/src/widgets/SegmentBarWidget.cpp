#include "SegmentBarWidget.h"

#include <QPainter>

SegmentBarWidget::SegmentBarWidget(QWidget* parent) : QWidget(parent) {
    setMinimumHeight(22);
    setMaximumHeight(26);
}

void SegmentBarWidget::setData(std::optional<quint64> totalBytes, const QVector<SegmentSnapshot>& segments) {
    totalBytes_ = totalBytes;
    segments_ = segments;
    update();
}

void SegmentBarWidget::paintEvent(QPaintEvent*) {
    QPainter p(this);
    const bool dark = palette().base().color().lightness() < 128;
    const QRect r = rect().adjusted(0, 0, -1, -1);
    p.fillRect(r, dark ? QColor(QStringLiteral("#0D1316")) : QColor(QStringLiteral("#FFFFFF")));

    const QColor fill(dark ? QStringLiteral("#2B94A6") : QStringLiteral("#1D7A8A"));
    const QColor crest(dark ? QStringLiteral("#9CE0E8") : QStringLiteral("#7ED1DC"));
    const QColor divider(dark ? QStringLiteral("#2A383F") : QStringLiteral("#9BB0BA"));

    if (totalBytes_.has_value() && *totalBytes_ > 0 && !segments_.isEmpty()) {
        const double total = static_cast<double>(*totalBytes_);
        const bool rtl = (layoutDirection() == Qt::RightToLeft);

        for (const auto& seg : segments_) {
            const double startFrac = static_cast<double>(seg.startByte) / total;
            const double endFrac = static_cast<double>(seg.flushedByte) / total;
            const int x0 = static_cast<int>(startFrac * r.width());
            const int x1 = static_cast<int>(endFrac * r.width());
            const int w = qMax(0, x1 - x0);
            if (w > 0) {
                const int drawX = rtl ? (r.right() - x1) : (r.left() + x0);
                p.fillRect(QRect(drawX, r.top() + 1, w, r.height() - 1), fill);
                p.fillRect(QRect(drawX, r.top() + 1, w, 1), crest);
            }
            const int markX = rtl ? (r.right() - x0) : (r.left() + x0);
            p.setPen(divider);
            p.drawLine(markX, r.top() + 1, markX, r.bottom() - 1);
        }
    }

    p.setPen(dark ? QColor(QStringLiteral("#364952")) : QColor(QStringLiteral("#8FA4AE")));
    p.drawRect(r);
}
