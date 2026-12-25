#include "BidiTextDelegate.h"

#include <QApplication>
#include <QPainter>

BidiTextDelegate::BidiTextDelegate(QObject* parent) : QStyledItemDelegate(parent) {}

void BidiTextDelegate::paint(QPainter* painter, const QStyleOptionViewItem& option, const QModelIndex& index) const {
    QStyleOptionViewItem opt(option);
    initStyleOption(&opt, index);
    // Middle-elide preserves file extensions (e.g. `.gguf`, `.tar.gz`) inside narrow columns.
    opt.textElideMode = Qt::ElideMiddle;
    const QStyle* style = opt.widget ? opt.widget->style() : QApplication::style();
    style->drawControl(QStyle::CE_ItemViewItem, &opt, painter, opt.widget);
}
