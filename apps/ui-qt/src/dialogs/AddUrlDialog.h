#pragma once

#include <QDialog>
#include <QLineEdit>
#include <QSpinBox>

class AddUrlDialog : public QDialog {
    Q_OBJECT
public:
    AddUrlDialog(const QString& defaultDir, int defaultConns, QWidget* parent = nullptr);

    QString url() const { return urlEdit_->text().trimmed(); }
    QString filename() const { return nameEdit_->text().trimmed(); }
    QString saveDir() const { return dirEdit_->text().trimmed(); }
    int connections() const { return connsSpin_->value(); }
    bool startImmediately() const { return startNow_; }

private:
    QLineEdit* urlEdit_ = nullptr;
    QLineEdit* nameEdit_ = nullptr;
    QLineEdit* dirEdit_ = nullptr;
    QSpinBox* connsSpin_ = nullptr;
    bool startNow_ = true;
};
