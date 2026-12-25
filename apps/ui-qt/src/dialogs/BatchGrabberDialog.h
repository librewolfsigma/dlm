#pragma once

#include <QDialog>
#include <QLabel>
#include <QLineEdit>
#include <QListWidget>
#include <QSpinBox>
#include <QStringList>

class BatchGrabberDialog : public QDialog {
    Q_OBJECT
public:
    BatchGrabberDialog(const QString& defaultDir, int defaultConns, QWidget* parent = nullptr);

    QStringList selectedUrls() const;
    QString saveDir() const { return dirEdit_->text().trimmed(); }
    int connections() const { return connsSpin_->value(); }
    bool startImmediately() const { return startNow_; }

private slots:
    void rebuildPreview();
    void setAllChecked(bool checked);

private:
    static QStringList expandPattern(const QString& pattern, bool* ok);

    QLineEdit* patternEdit_ = nullptr;
    QListWidget* previewList_ = nullptr;
    QLabel* countLabel_ = nullptr;
    QLineEdit* dirEdit_ = nullptr;
    QSpinBox* connsSpin_ = nullptr;
    bool startNow_ = true;
};
