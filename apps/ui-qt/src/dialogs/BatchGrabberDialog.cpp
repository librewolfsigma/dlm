#include "BatchGrabberDialog.h"
#include "i18n/LocaleManager.h"
#include "ipc/ProtocolTypes.h"

#include <QFileDialog>
#include <QFormLayout>
#include <QHBoxLayout>
#include <QPushButton>
#include <QRegularExpression>
#include <QVBoxLayout>

static constexpr int kMaxBatchUrls = 500;

BatchGrabberDialog::BatchGrabberDialog(const QString& defaultDir, int defaultConns, QWidget* parent)
    : QDialog(parent) {
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("dialog.batch.title")));
    resize(560, 420);

    patternEdit_ = new QLineEdit(this);
    patternEdit_->setLayoutDirection(Qt::LeftToRight);
    patternEdit_->setPlaceholderText(QStringLiteral("https://example.com/file_[01..10].zip"));
    auto* previewBtn = new QPushButton(loc.t(QStringLiteral("dialog.batch.preview")), this);
    connect(previewBtn, &QPushButton::clicked, this, &BatchGrabberDialog::rebuildPreview);
    connect(patternEdit_, &QLineEdit::textChanged, this, &BatchGrabberDialog::rebuildPreview);

    auto* patRow = new QHBoxLayout();
    patRow->addWidget(patternEdit_, 1);
    patRow->addWidget(previewBtn);

    previewList_ = new QListWidget(this);
    previewList_->setLayoutDirection(Qt::LeftToRight);

    countLabel_ = new QLabel(this);
    auto* allBtn = new QPushButton(loc.t(QStringLiteral("dialog.batch.select_all")), this);
    auto* noneBtn = new QPushButton(loc.t(QStringLiteral("dialog.batch.select_none")), this);
    connect(allBtn, &QPushButton::clicked, this, [this]() { setAllChecked(true); });
    connect(noneBtn, &QPushButton::clicked, this, [this]() { setAllChecked(false); });
    auto* selRow = new QHBoxLayout();
    selRow->addWidget(countLabel_, 1);
    selRow->addWidget(allBtn);
    selRow->addWidget(noneBtn);

    dirEdit_ = new QLineEdit(defaultDir, this);
    dirEdit_->setLayoutDirection(Qt::LeftToRight);
    auto* browse = new QPushButton(loc.t(QStringLiteral("dialog.add_url.browse")), this);
    connect(browse, &QPushButton::clicked, this, [this]() {
        const QString d = QFileDialog::getExistingDirectory(this, {}, dirEdit_->text());
        if (!d.isEmpty()) dirEdit_->setText(d);
    });
    auto* dirRow = new QHBoxLayout();
    dirRow->addWidget(dirEdit_, 1);
    dirRow->addWidget(browse);

    connsSpin_ = new QSpinBox(this);
    connsSpin_->setRange(1, 32);
    connsSpin_->setValue(qBound(1, defaultConns, 32));

    auto* form = new QFormLayout();
    form->addRow(loc.t(QStringLiteral("dialog.batch.pattern")), patRow);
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
    root->addWidget(previewList_, 1);
    root->addLayout(selRow);
    root->addLayout(btns);

    rebuildPreview();
}

QStringList BatchGrabberDialog::expandPattern(const QString& pattern, bool* ok) {
    *ok = false;
    const QString trimmed = pattern.trimmed();
    if (trimmed.isEmpty()) return {};

    static const QRegularExpression re(QStringLiteral(R"(\[(\d+)\.\.(\d+)(?::(\d+))?\])"));
    const auto m = re.match(trimmed);
    if (!m.hasMatch()) {
        if (trimmed.startsWith(QStringLiteral("http://")) ||
            trimmed.startsWith(QStringLiteral("https://"))) {
            *ok = true;
            return {trimmed};
        }
        return {};
    }

    const QString startStr = m.captured(1);
    bool sOk = false, eOk = false, stepOk = true;
    const qulonglong start = startStr.toULongLong(&sOk);
    const qulonglong end = m.captured(2).toULongLong(&eOk);
    const qulonglong step = m.captured(3).isEmpty() ? 1ULL : m.captured(3).toULongLong(&stepOk);
    if (!sOk || !eOk || !stepOk || step == 0 || end < start) return {};

    const qulonglong count = (end - start) / step + 1;
    if (count > static_cast<qulonglong>(kMaxBatchUrls)) return {};

    const int width = startStr.startsWith(QLatin1Char('0')) ? startStr.size() : 0;
    const QString prefix = trimmed.left(m.capturedStart(0));
    const QString suffix = trimmed.mid(m.capturedEnd(0));

    QStringList out;
    out.reserve(static_cast<int>(count));
    for (qulonglong cur = start; cur <= end;) {
        const QString num = (width > 0) ? QStringLiteral("%1").arg(cur, qMin(width, 20), 10, QLatin1Char('0'))
                                        : QString::number(cur);
        const QString url = prefix + num + suffix;
        if (!url.startsWith(QStringLiteral("http://")) &&
            !url.startsWith(QStringLiteral("https://"))) {
            return {};
        }
        out.append(url);
        if (end - cur < step) break;
        cur += step;
    }
    *ok = true;
    return out;
}

void BatchGrabberDialog::rebuildPreview() {
    const auto& loc = LocaleManager::instance();
    bool ok = false;
    const QStringList urls = expandPattern(patternEdit_->text(), &ok);
    previewList_->clear();

    if (!ok) {
        countLabel_->setText(patternEdit_->text().trimmed().isEmpty()
                                 ? loc.tFormat(QStringLiteral("dialog.batch.count"), {{QStringLiteral("count"), QStringLiteral("0")}})
                                 : loc.t(QStringLiteral("dialog.batch.error_invalid")));
        return;
    }
    for (const QString& u : urls) {
        auto* item = new QListWidgetItem(bidiIsolate(u), previewList_);
        item->setData(Qt::UserRole, u);
        item->setFlags(item->flags() | Qt::ItemIsUserCheckable);
        item->setCheckState(Qt::Checked);
    }
    countLabel_->setText(loc.tFormat(QStringLiteral("dialog.batch.count"),
                                     {{QStringLiteral("count"), QString::number(urls.size())}}));
}

void BatchGrabberDialog::setAllChecked(bool checked) {
    const Qt::CheckState st = checked ? Qt::Checked : Qt::Unchecked;
    for (int i = 0; i < previewList_->count(); ++i) {
        previewList_->item(i)->setCheckState(st);
    }
}

QStringList BatchGrabberDialog::selectedUrls() const {
    QStringList out;
    for (int i = 0; i < previewList_->count(); ++i) {
        const auto* item = previewList_->item(i);
        if (item->checkState() == Qt::Checked) {
            out.append(item->data(Qt::UserRole).toString());
        }
    }
    return out;
}
