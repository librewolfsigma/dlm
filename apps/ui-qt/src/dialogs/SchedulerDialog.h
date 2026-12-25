#pragma once

#include "ipc/DaemonClient.h"

#include <QCheckBox>
#include <QComboBox>
#include <QDialog>
#include <QJsonObject>
#include <QSpinBox>
#include <QTimeEdit>

class SchedulerDialog : public QDialog {
    Q_OBJECT
public:
    SchedulerDialog(DaemonClient* client, QWidget* parent = nullptr);

private slots:
    void saveQueue();

private:
    void loadQueues();

    DaemonClient* client_ = nullptr;
    QString queueId_ = QStringLiteral("q_main");
    QString queueName_ = QStringLiteral("Main Queue");
    QSpinBox* maxConcSpin_ = nullptr;
    QCheckBox* startChk_ = nullptr;
    QTimeEdit* startTime_ = nullptr;
    QCheckBox* stopChk_ = nullptr;
    QTimeEdit* stopTime_ = nullptr;
    QComboBox* postCombo_ = nullptr;
};
