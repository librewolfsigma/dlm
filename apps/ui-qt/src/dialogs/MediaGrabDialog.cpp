#include "MediaGrabDialog.h"
#include "i18n/LocaleManager.h"
#include "ipc/ProtocolTypes.h"

#include <QHBoxLayout>
#include <QHeaderView>
#include <QJsonArray>
#include <QVBoxLayout>

MediaGrabDialog::MediaGrabDialog(DaemonClient* client, const QString& defaultDir, QWidget* parent)
    : QDialog(parent), client_(client), defaultDir_(defaultDir) {
    setAttribute(Qt::WA_DeleteOnClose, true);
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("dialog.media.title")));
    resize(620, 380);

    urlEdit_ = new QLineEdit(this);
    urlEdit_->setLayoutDirection(Qt::LeftToRight);
    probeBtn_ = new QPushButton(loc.t(QStringLiteral("dialog.media.probe")), this);
    connect(probeBtn_, &QPushButton::clicked, this, &MediaGrabDialog::onProbe);
    auto* topRow = new QHBoxLayout();
    topRow->addWidget(new QLabel(loc.t(QStringLiteral("dialog.media.url")), this));
    topRow->addWidget(urlEdit_, 1);
    topRow->addWidget(probeBtn_);

    statusLabel_ = new QLabel(this);

    table_ = new QTableWidget(0, 5, this);
    table_->setHorizontalHeaderLabels({
        loc.t(QStringLiteral("dialog.media.col_id")),
        loc.t(QStringLiteral("dialog.media.col_ext")),
        loc.t(QStringLiteral("dialog.media.col_res")),
        loc.t(QStringLiteral("dialog.media.col_codecs")),
        loc.t(QStringLiteral("dialog.media.col_size")),
    });
    table_->setSelectionBehavior(QAbstractItemView::SelectRows);
    table_->setSelectionMode(QAbstractItemView::SingleSelection);
    table_->setEditTriggers(QAbstractItemView::NoEditTriggers);
    table_->verticalHeader()->setVisible(false);
    table_->verticalHeader()->setDefaultSectionSize(24);
    table_->horizontalHeader()->setStretchLastSection(true);
    connect(table_, &QTableWidget::doubleClicked, this, &MediaGrabDialog::onDownload);

    downloadBtn_ = new QPushButton(loc.t(QStringLiteral("dialog.media.download")), this);
    downloadBtn_->setEnabled(false);
    auto* closeBtn = new QPushButton(loc.t(QStringLiteral("dialog.close")), this);
    connect(downloadBtn_, &QPushButton::clicked, this, &MediaGrabDialog::onDownload);
    connect(closeBtn, &QPushButton::clicked, this, &QDialog::close);

    auto* btns = new QHBoxLayout();
    btns->addWidget(statusLabel_, 1);
    btns->addWidget(downloadBtn_);
    btns->addWidget(closeBtn);

    auto* root = new QVBoxLayout(this);
    root->addLayout(topRow);
    root->addWidget(table_, 1);
    root->addLayout(btns);
}

void MediaGrabDialog::onProbe() {
    const QString url = urlEdit_->text().trimmed();
    if (url.isEmpty()) return;
    const auto& loc = LocaleManager::instance();
    probeBtn_->setEnabled(false);
    downloadBtn_->setEnabled(false);
    statusLabel_->setText(loc.t(QStringLiteral("dialog.media.probing")));
    table_->setRowCount(0);

    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("probe_media"));
    req.insert(QStringLiteral("url"), url);
    client_->sendRequest(req, [this](bool ok, const QJsonObject& payload, const QString& err) {
        probeBtn_->setEnabled(true);
        if (!ok) {
            statusLabel_->setText(err);
            return;
        }
        title_ = payload.value(QStringLiteral("title")).toString();
        statusLabel_->setText(bidiIsolate(title_));
        const QJsonArray formats = payload.value(QStringLiteral("formats")).toArray();
        table_->setRowCount(formats.size());
        for (int i = 0; i < formats.size(); ++i) {
            const QJsonObject f = formats.at(i).toObject();
            const QString id = f.value(QStringLiteral("format_id")).toString();
            const QString ext = f.value(QStringLiteral("ext")).toString();
            const int h = f.value(QStringLiteral("height")).toInt(0);
            const QString res = h > 0 ? QStringLiteral("%1p").arg(h) : QStringLiteral("-");
            const QString codecs = QStringLiteral("%1 / %2").arg(
                f.value(QStringLiteral("vcodec")).toString(QStringLiteral("-")),
                f.value(QStringLiteral("acodec")).toString(QStringLiteral("-")));
            const QString size = f.value(QStringLiteral("filesize")).isNull()
                                     ? QStringLiteral("-")
                                     : formatBytes(static_cast<quint64>(f.value(QStringLiteral("filesize")).toDouble(0)));

            table_->setItem(i, 0, new QTableWidgetItem(bidiIsolate(id)));
            table_->item(i, 0)->setData(Qt::UserRole, id);
            table_->setItem(i, 1, new QTableWidgetItem(bidiIsolate(ext)));
            table_->setItem(i, 2, new QTableWidgetItem(bidiIsolate(res)));
            table_->setItem(i, 3, new QTableWidgetItem(bidiIsolate(codecs)));
            table_->setItem(i, 4, new QTableWidgetItem(size));
        }
        downloadBtn_->setEnabled(formats.size() > 0);
        if (formats.size() > 0) table_->selectRow(formats.size() - 1);
    });
}

void MediaGrabDialog::onDownload() {
    const int row = table_->currentRow();
    if (row < 0) return;
    const QString fmt = table_->item(row, 0)->data(Qt::UserRole).toString();
    const QString url = urlEdit_->text().trimmed();
    if (url.isEmpty() || fmt.isEmpty()) return;

    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("add_media_job"));
    req.insert(QStringLiteral("url"), url);
    req.insert(QStringLiteral("format_selector"), fmt);
    req.insert(QStringLiteral("save_dir"), defaultDir_);
    client_->sendRequest(req, [this](bool ok, const QJsonObject&, const QString& err) {
        if (ok) accept();
        else statusLabel_->setText(err);
    });
}
