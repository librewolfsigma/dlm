#include "AddUrlDialog.h"
#include "i18n/LocaleManager.h"

#include <QClipboard>
#include <QFileDialog>
#include <QFormLayout>
#include <QGuiApplication>
#include <QHBoxLayout>
#include <QPushButton>
#include <QVBoxLayout>

AddUrlDialog::AddUrlDialog(const QString& defaultDir, int defaultConns, QWidget* parent)
    : QDialog(parent) {
    setAttribute(Qt::WA_DeleteOnClose, false); // caller reads fields synchronously via exec()
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("dialog.add_url.title")));
    resize(480, 180);

    urlEdit_ = new QLineEdit(this);
    urlEdit_->setLayoutDirection(Qt::LeftToRight);
    const QString clip = QGuiApplication::clipboard()->text().trimmed();
    if (clip.startsWith(QStringLiteral("http://")) || clip.startsWith(QStringLiteral("https://"))) {
        urlEdit_->setText(clip);
    }

    nameEdit_ = new QLineEdit(this);
    nameEdit_->setLayoutDirection(Qt::LeftToRight);

    dirEdit_ = new QLineEdit(defaultDir, this);
    dirEdit_->setLayoutDirection(Qt::LeftToRight);
    auto* browseBtn = new QPushButton(loc.t(QStringLiteral("dialog.add_url.browse")), this);
    connect(browseBtn, &QPushButton::clicked, this, [this]() {
        const QString picked = QFileDialog::getExistingDirectory(this, {}, dirEdit_->text());
        if (!picked.isEmpty()) dirEdit_->setText(picked);
    });
    auto* dirRow = new QHBoxLayout();
    dirRow->addWidget(dirEdit_, 1);
    dirRow->addWidget(browseBtn);

    connsSpin_ = new QSpinBox(this);
    connsSpin_->setRange(1, 32);
    connsSpin_->setValue(qBound(1, defaultConns, 32));

    auto* form = new QFormLayout();
    form->addRow(loc.t(QStringLiteral("dialog.add_url.url")), urlEdit_);
    form->addRow(loc.t(QStringLiteral("dialog.add_url.filename")), nameEdit_);
    form->addRow(loc.t(QStringLiteral("dialog.add_url.save_dir")), dirRow);
    form->addRow(loc.t(QStringLiteral("dialog.add_url.connections")), connsSpin_);

    auto* startBtn = new QPushButton(loc.t(QStringLiteral("dialog.add_url.start_now")), this);
    startBtn->setDefault(true);
    auto* laterBtn = new QPushButton(loc.t(QStringLiteral("dialog.add_url.download_later")), this);
    auto* cancelBtn = new QPushButton(loc.t(QStringLiteral("dialog.cancel")), this);

    connect(startBtn, &QPushButton::clicked, this, [this]() {
        startNow_ = true;
        accept();
    });
    connect(laterBtn, &QPushButton::clicked, this, [this]() {
        startNow_ = false;
        accept();
    });
    connect(cancelBtn, &QPushButton::clicked, this, &QDialog::reject);

    auto* btns = new QHBoxLayout();
    btns->addStretch(1);
    btns->addWidget(laterBtn);
    btns->addWidget(startBtn);
    btns->addWidget(cancelBtn);

    auto* root = new QVBoxLayout(this);
    root->addLayout(form);
    root->addStretch(1);
    root->addLayout(btns);
}
