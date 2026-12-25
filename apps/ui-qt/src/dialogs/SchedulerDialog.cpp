#include "SchedulerDialog.h"
#include "i18n/LocaleManager.h"

#include <QFormLayout>
#include <QHBoxLayout>
#include <QJsonArray>
#include <QPushButton>
#include <QTime>
#include <QVBoxLayout>

SchedulerDialog::SchedulerDialog(DaemonClient* client, QWidget* parent)
    : QDialog(parent), client_(client) {
    setAttribute(Qt::WA_DeleteOnClose, true);
    const auto& loc = LocaleManager::instance();
    setWindowTitle(loc.t(QStringLiteral("dialog.scheduler.title")));
    resize(420, 240);

    maxConcSpin_ = new QSpinBox(this);
    maxConcSpin_->setRange(1, 32);
    maxConcSpin_->setValue(3);

    startChk_ = new QCheckBox(loc.t(QStringLiteral("dialog.scheduler.enable_start")), this);
    startTime_ = new QTimeEdit(QTime(2, 0), this);
    startTime_->setDisplayFormat(QStringLiteral("HH:mm"));
    startTime_->setLayoutDirection(Qt::LeftToRight);
    startTime_->setEnabled(false);
    connect(startChk_, &QCheckBox::toggled, startTime_, &QTimeEdit::setEnabled);

    stopChk_ = new QCheckBox(loc.t(QStringLiteral("dialog.scheduler.enable_stop")), this);
    stopTime_ = new QTimeEdit(QTime(7, 0), this);
    stopTime_->setDisplayFormat(QStringLiteral("HH:mm"));
    stopTime_->setLayoutDirection(Qt::LeftToRight);
    stopTime_->setEnabled(false);
    connect(stopChk_, &QCheckBox::toggled, stopTime_, &QTimeEdit::setEnabled);

    postCombo_ = new QComboBox(this);
    postCombo_->addItem(loc.t(QStringLiteral("dialog.scheduler.post_none")), QStringLiteral("none"));
    postCombo_->addItem(loc.t(QStringLiteral("dialog.scheduler.post_exit")), QStringLiteral("exit"));
    postCombo_->addItem(loc.t(QStringLiteral("dialog.scheduler.post_sleep")), QStringLiteral("sleep"));
#ifndef Q_OS_MACOS
    // macOS has no user-space hibernate toggle: hide the option entirely.
    postCombo_->addItem(loc.t(QStringLiteral("dialog.scheduler.post_hibernate")), QStringLiteral("hibernate"));
#endif
    postCombo_->addItem(loc.t(QStringLiteral("dialog.scheduler.post_shutdown")), QStringLiteral("shutdown"));

    auto* form = new QFormLayout();
    form->addRow(loc.t(QStringLiteral("dialog.scheduler.max_concurrent")), maxConcSpin_);
    form->addRow(startChk_, startTime_);
    form->addRow(stopChk_, stopTime_);
    form->addRow(loc.t(QStringLiteral("dialog.scheduler.post_action")), postCombo_);

    auto* saveBtn = new QPushButton(loc.t(QStringLiteral("dialog.scheduler.save")), this);
    saveBtn->setDefault(true);
    auto* closeBtn = new QPushButton(loc.t(QStringLiteral("dialog.close")), this);
    connect(saveBtn, &QPushButton::clicked, this, &SchedulerDialog::saveQueue);
    connect(closeBtn, &QPushButton::clicked, this, &QDialog::close);

    auto* btns = new QHBoxLayout();
    btns->addStretch(1);
    btns->addWidget(saveBtn);
    btns->addWidget(closeBtn);

    auto* root = new QVBoxLayout(this);
    root->addLayout(form);
    root->addStretch(1);
    root->addLayout(btns);

    loadQueues();
}

void SchedulerDialog::loadQueues() {
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("list_queues"));
    client_->sendRequest(req, [this](bool ok, const QJsonObject& payload, const QString&) {
        if (!ok) return;
        const QJsonArray items = payload.value(QStringLiteral("items")).toArray();
        if (items.isEmpty()) return;
        const QJsonObject q = items.first().toObject();
        queueId_ = q.value(QStringLiteral("id")).toString(QStringLiteral("q_main"));
        queueName_ = q.value(QStringLiteral("name")).toString(QStringLiteral("Main Queue"));
        maxConcSpin_->setValue(q.value(QStringLiteral("max_concurrent")).toInt(3));

        const QString sTime = q.value(QStringLiteral("start_time")).toString();
        if (!sTime.isEmpty()) {
            startChk_->setChecked(true);
            startTime_->setTime(QTime::fromString(sTime, QStringLiteral("HH:mm")));
        }
        const QString eTime = q.value(QStringLiteral("stop_time")).toString();
        if (!eTime.isEmpty()) {
            stopChk_->setChecked(true);
            stopTime_->setTime(QTime::fromString(eTime, QStringLiteral("HH:mm")));
        }
        const int idx = postCombo_->findData(q.value(QStringLiteral("post_action")).toString(QStringLiteral("none")));
        if (idx >= 0) postCombo_->setCurrentIndex(idx);
    });
}

void SchedulerDialog::saveQueue() {
    QJsonObject req;
    req.insert(QStringLiteral("type"), QStringLiteral("update_queue"));
    req.insert(QStringLiteral("queue_id"), queueId_);
    req.insert(QStringLiteral("name"), queueName_);
    req.insert(QStringLiteral("max_concurrent"), maxConcSpin_->value());
    req.insert(QStringLiteral("start_time"),
               startChk_->isChecked() ? QJsonValue(startTime_->time().toString(QStringLiteral("HH:mm")))
                                      : QJsonValue::Null);
    req.insert(QStringLiteral("stop_time"),
               stopChk_->isChecked() ? QJsonValue(stopTime_->time().toString(QStringLiteral("HH:mm")))
                                     : QJsonValue::Null);
    req.insert(QStringLiteral("post_action"), postCombo_->currentData().toString());
    client_->sendRequest(req, [this](bool ok, const QJsonObject&, const QString&) {
        if (ok) accept();
    });
}
