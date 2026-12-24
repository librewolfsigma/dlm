#pragma once

#include "ipc/ProtocolTypes.h"
#include "widgets/SegmentBarWidget.h"

#include <QDialog>
#include <QLabel>
#include <QProgressBar>
#include <QPushButton>

class ProgressDialog : public QDialog {
    Q_OBJECT
public:
    explicit ProgressDialog(const JobSummary& job, QWidget* parent = nullptr);
    QString jobId() const { return jobId_; }
    void updateJob(const JobSummary& job);

signals:
    void pauseRequested(const QString& jobId);
    void resumeRequested(const QString& jobId);

private:
    QString jobId_;
    QLabel* urlLabel_ = nullptr;
    QLabel* statusVal_ = nullptr;
    QLabel* sizeVal_ = nullptr;
    QLabel* downloadedVal_ = nullptr;
    QLabel* rateVal_ = nullptr;
    QLabel* etaVal_ = nullptr;
    QLabel* resumeVal_ = nullptr;
    QProgressBar* bar_ = nullptr;
    SegmentBarWidget* segBar_ = nullptr;
    QPushButton* toggleBtn_ = nullptr;
    bool isRunning_ = false;
};
