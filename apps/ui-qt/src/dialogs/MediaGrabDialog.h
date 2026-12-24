#pragma once

#include "ipc/DaemonClient.h"

#include <QDialog>
#include <QLabel>
#include <QLineEdit>
#include <QPushButton>
#include <QTableWidget>

class MediaGrabDialog : public QDialog {
    Q_OBJECT
public:
    MediaGrabDialog(DaemonClient* client, const QString& defaultDir, QWidget* parent = nullptr);

private slots:
    void onProbe();
    void onDownload();

private:
    DaemonClient* client_ = nullptr;
    QString defaultDir_;
    QString title_;
    QLineEdit* urlEdit_ = nullptr;
    QPushButton* probeBtn_ = nullptr;
    QPushButton* downloadBtn_ = nullptr;
    QLabel* statusLabel_ = nullptr;
    QTableWidget* table_ = nullptr;
};
