#include "ProgressDialog.h"
#include "i18n/LocaleManager.h"

#include <QFormLayout>
#include <QHBoxLayout>
#include <QVBoxLayout>

ProgressDialog::ProgressDialog(const JobSummary& job, QWidget* parent)
    : QDialog(parent), jobId_(job.id) {
    setAttribute(Qt::WA_DeleteOnClose, true); // zero RAM when closed
    resize(480, 260);

    const auto& loc = LocaleManager::instance();
    urlLabel_ = new QLabel(bidiIsolate(job.url), this);
    urlLabel_->setWordWrap(false);
    urlLabel_->setTextInteractionFlags(Qt::TextSelectableByMouse);

    statusVal_ = new QLabel(this);
    sizeVal_ = new QLabel(this);
    downloadedVal_ = new QLabel(this);
    rateVal_ = new QLabel(this);
    etaVal_ = new QLabel(this);
    resumeVal_ = new QLabel(this);

    auto* form = new QFormLayout();
    form->addRow(loc.t(QStringLiteral("dialog.progress.status")), statusVal_);
    form->addRow(loc.t(QStringLiteral("dialog.progress.file_size")), sizeVal_);
    form->addRow(loc.t(QStringLiteral("dialog.progress.downloaded")), downloadedVal_);
    form->addRow(loc.t(QStringLiteral("dialog.progress.transfer_rate")), rateVal_);
    form->addRow(loc.t(QStringLiteral("dialog.progress.time_left")), etaVal_);
    form->addRow(loc.t(QStringLiteral("dialog.progress.resumable")), resumeVal_);

    bar_ = new QProgressBar(this);
    bar_->setRange(0, 1000);
    bar_->setTextVisible(true);

    segBar_ = new SegmentBarWidget(this);

    toggleBtn_ = new QPushButton(this);
    auto* closeBtn = new QPushButton(loc.t(QStringLiteral("dialog.close")), this);

    connect(toggleBtn_, &QPushButton::clicked, this, [this]() {
        if (isRunning_) emit pauseRequested(jobId_);
        else emit resumeRequested(jobId_);
    });
    connect(closeBtn, &QPushButton::clicked, this, &QDialog::close);

    auto* btns = new QHBoxLayout();
    btns->addStretch(1);
    btns->addWidget(toggleBtn_);
    btns->addWidget(closeBtn);

    auto* root = new QVBoxLayout(this);
    root->addWidget(urlLabel_);
    root->addLayout(form);
    root->addWidget(bar_);
    root->addWidget(new QLabel(loc.t(QStringLiteral("dialog.progress.segments")), this));
    root->addWidget(segBar_);
    root->addLayout(btns);

    updateJob(job);
}

void ProgressDialog::updateJob(const JobSummary& job) {
    const auto& loc = LocaleManager::instance();
    const double pct = job.progressRatio() * 100.0;
    setWindowTitle(QStringLiteral("%1% — %2").arg(QString::number(pct, 'f', 1), bidiIsolate(job.filename)));

    statusVal_->setText(loc.t(QStringLiteral("state.%1").arg(job.state)));
    sizeVal_->setText(job.totalBytes.has_value() ? formatBytes(*job.totalBytes)
                                                 : loc.t(QStringLiteral("common.unknown")));
    downloadedVal_->setText(formatBytes(job.downloadedBytes));
    rateVal_->setText(job.speedBps > 0 ? formatSpeed(job.speedBps) : QStringLiteral("0 B/s"));
    etaVal_->setText(formatEta(job.etaSeconds));
    resumeVal_->setText(job.supportsRanges ? loc.t(QStringLiteral("dialog.progress.yes"))
                                           : loc.t(QStringLiteral("dialog.progress.no")));

    bar_->setValue(static_cast<int>(job.progressRatio() * 1000.0));
    segBar_->setData(job.totalBytes, job.segments);

    isRunning_ = (job.state == QStringLiteral("downloading") ||
                  job.state == QStringLiteral("probing") ||
                  job.state == QStringLiteral("queued"));
    toggleBtn_->setText(isRunning_ ? loc.t(QStringLiteral("toolbar.stop"))
                                   : loc.t(QStringLiteral("toolbar.resume")));
}
